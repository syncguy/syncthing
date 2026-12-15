// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

// A potential ordinary rename source stays protected across iterations and
// restarts. The target's successful installation proves nothing about the
// current contents of the source. The existing KV table stores the pairing;
// no protocol or schema changes are necessary.
type renameSourceGuard struct {
	Basis    protocol.FileInfo
	Target   string
	Observed bool `json:",omitempty"`
}

// Source observation is serialized against destructive mutations of the
// source folder, not against the destination writer. A failed durable write
// leaves a fail-closed in-process ticket until it can be retried.
type sourceObservationGate struct {
	sync.RWMutex
	mu      sync.Mutex
	pending map[string]renameSourceGuard
}

func (m *model) sourceObservationGate(folderID string) *sourceObservationGate {
	g, _ := m.sourceObservationGates.LoadOrStore(folderID, &sourceObservationGate{})
	return g.(*sourceObservationGate)
}

func (f *folder) lockSourceMutation() func() {
	g := f.model.sourceObservationGate(f.folderID)
	g.Lock()
	return g.Unlock
}

func renameGuardPrefix(folderID string) string {
	return "rh-rename-guard/v1/" + base64.RawURLEncoding.EncodeToString([]byte(folderID)) + "/"
}

func renameGuardKey(folderID, name string) string {
	return renameGuardPrefix(folderID) + base64.RawURLEncoding.EncodeToString([]byte(name)) + "/"
}

func (f *folder) renameGuardPrefix() string {
	return renameGuardPrefix(f.folderID)
}

func (f *folder) renameGuardKey(name string) string {
	return renameGuardKey(f.folderID, name)
}

func readRenameGuard(database db.DB, folderID, name string) (*renameSourceGuard, error) {
	key := renameGuardKey(folderID, name)
	var guard *renameSourceGuard
	it, errFn := database.PrefixKV(key)
	for entry := range it {
		if entry.Key != key {
			continue
		}
		var g renameSourceGuard
		if err := json.Unmarshal(entry.Value, &g); err != nil {
			return nil, err
		}
		if g.Basis.Name != name || g.Target == "" || g.Basis.Type != protocol.FileInfoTypeFile || g.Basis.IsDeleted() {
			return nil, errors.New("invalid rename source guard")
		}
		guard = &g
		break
	}
	return guard, errFn()
}

func (f *folder) readRenameGuard(name string) (*renameSourceGuard, error) {
	g := f.model.sourceObservationGate(f.folderID)
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, pending := g.pending[name]; pending {
		return nil, errors.New("source mismatch protection pending durable write")
	}
	return readRenameGuard(f.db, f.folderID, name)
}

func persistObservedSource(database db.DB, folderID string, observed renameSourceGuard) error {
	guard, err := readRenameGuard(database, folderID, observed.Basis.Name)
	if err != nil {
		return err
	}
	if guard != nil {
		observed = *guard
		observed.Observed = true
	}
	data, err := json.Marshal(observed)
	if err != nil {
		return err
	}
	return database.PutKV(renameGuardKey(folderID, observed.Basis.Name), data)
}

// The caller holds the source read gate during the read and observation.
// Only the indexed generation which actually advertised this block is
// eligible. No folder runner is called synchronously from a copier.
func (f *sendReceiveFolder) protectObservedSource(folderID, name string, offset int64, block protocol.BlockInfo, target string) error {
	database := f.model.sdb
	if folderID == f.ID {
		database = f.db
	}
	g := f.model.sourceObservationGate(folderID)
	g.mu.Lock()
	defer g.mu.Unlock()
	basis, ok, err := database.GetDeviceFile(folderID, protocol.LocalDeviceID, name)
	if err != nil {
		return err
	}
	if !ok || basis.IsDeleted() || basis.IsInvalid() || basis.Type != protocol.FileInfoTypeFile {
		return nil
	}
	for _, b := range basis.Blocks {
		if b.Offset == offset && b.Size == block.Size && bytes.Equal(b.Hash, block.Hash) {
			record := renameSourceGuard{Basis: basis, Target: target, Observed: true}
			if err := persistObservedSource(database, folderID, record); err != nil {
				if g.pending == nil {
					g.pending = make(map[string]renameSourceGuard)
				}
				g.pending[name] = record
				return fmt.Errorf("recording observed source mismatch: %w", err)
			}
			delete(g.pending, name)
			return nil
		}
	}
	return nil
}

func (f *sendReceiveFolder) protectRenameSource(basis, target protocol.FileInfo) error {
	if f.Type == config.FolderTypeReceiveEncrypted {
		return nil
	}
	g := f.model.sourceObservationGate(f.folderID)
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, pending := g.pending[basis.Name]; pending {
		return errors.New("source mismatch protection pending durable write")
	}
	guard, err := readRenameGuard(f.db, f.folderID, basis.Name)
	if err != nil || guard != nil {
		return err
	}
	data, err := json.Marshal(renameSourceGuard{Basis: basis, Target: target.Name})
	if err != nil {
		return err
	}
	if err := f.db.PutKV(f.renameGuardKey(basis.Name), data); err != nil {
		return fmt.Errorf("recording rename source protection: %w", err)
	}
	return nil
}

// Check only potential rename sources, including the invalid/MustRescan
// branch. A normal deletion of an unrelated file incurs no full-file hash.
// The guard remains until the deletion is confirmed in the index.
func (f *sendReceiveFolder) checkRenameSourceDeletion(ctx context.Context, desired, current protocol.FileInfo, hasCurrent bool) error {
	guard, err := f.readRenameGuard(desired.Name)
	if err != nil || guard == nil {
		return err
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(desired.Name)); err != nil {
		if deletionPathAbsent(err) {
			return nil
		}
		return err
	}
	if !hasCurrent || current.IsDeleted() || current.IsInvalid() || current.Type != protocol.FileInfoTypeFile {
		if hasCurrent && current.MustRescan() {
			f.ScheduleForceRescan(current)
		}
		// A committed tombstone and positive absence may be cleaned by
		// reconciliation; do not delete a new object using an invalid basis.
		if _, err := f.mtimefs.Lstat(desired.Name); fs.IsNotExist(err) {
			return nil
		}
		return errors.New("protected rename source requires a valid rescanned generation")
	}
	if _, err := f.mtimefs.Lstat(desired.Name); fs.IsNotExist(err) {
		return nil
	}
	if _, err := f.verifyRenameContent(ctx, desired.Name, current); err != nil {
		if errors.Is(err, errModified) {
			f.ScheduleForceRescan(current)
		}
		return fmt.Errorf("protected rename source verification: %w", err)
	}
	if !current.BlocksEqual(guard.Basis) {
		// A confirmed local modification is not expendable merely because
		// the other pathname was installed. Require the ordinary conflict
		// path to retain it, otherwise defer rather than discard it.
		if !desired.InConflictWith(current) || f.MaxConflicts == 0 || isConflict(current.Name) {
			return errors.New("protected rename source has new local contents; conflict preservation required")
		}
	}
	return nil
}

// Reclaim guards only after a committed tombstone and positive absence, or
// a new valid source generation with no pending remote deletion. Snapshot the
// iterator before writing the same database.
func (f *folder) reconcileRenameGuards() error {
	g := f.model.sourceObservationGate(f.folderID)
	g.mu.Lock()
	defer g.mu.Unlock()
	for name, guard := range g.pending {
		if err := persistObservedSource(f.db, f.folderID, guard); err != nil {
			return err
		}
		delete(g.pending, name)
	}
	var entries []db.KeyValue
	it, errFn := f.db.PrefixKV(f.renameGuardPrefix())
	for entry := range it {
		entries = append(entries, entry)
	}
	if err := errFn(); err != nil {
		return err
	}
	for _, entry := range entries {
		var guard renameSourceGuard
		if err := json.Unmarshal(entry.Value, &guard); err != nil {
			return err
		}
		name := guard.Basis.Name
		if entry.Key != f.renameGuardKey(name) || name == "" {
			return errors.New("invalid rename source guard key")
		}
		local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		if err != nil {
			return err
		}
		if guard.Observed && ok && !local.IsDeleted() &&
			(local.MustRescan() || !local.IsInvalid() && sameInstallGeneration(local, guard.Basis)) {
			f.ScheduleForceRescan(local)
		}
		clear := false
		if ok && local.IsDeleted() {
			if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(name)); err != nil {
				clear = deletionPathAbsent(err)
			} else {
				_, err := f.mtimefs.Lstat(name)
				clear = fs.IsNotExist(err)
			}
		} else if ok && !local.IsInvalid() && !sameInstallGeneration(local, guard.Basis) {
			global, found, err := f.db.GetGlobalFile(f.folderID, name)
			if err != nil {
				return err
			}
			clear = found && !global.IsDeleted() && sameInstallGeneration(global, local)
		}
		if clear {
			if err := f.db.DeleteKV(entry.Key); err != nil {
				return err
			}
		}
	}
	return nil
}
