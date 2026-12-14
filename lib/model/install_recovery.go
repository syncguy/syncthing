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

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

// The existing KV table stores only unresolved regular-file installations.
// No BEP or SQLite schema changes are necessary. A record is written before
// moving the old file and removed only after a confirmed index update or
// verified rollback. A crash can leave a record, not a fabricated tombstone.
type installIntent struct {
	Target   protocol.FileInfo
	Basis    protocol.FileInfo
	HasBasis bool
	Temp     string
}

func (f *folder) installIntentPrefix() string {
	return "rh-install/v1/" + base64.RawURLEncoding.EncodeToString([]byte(f.folderID)) + "/"
}

func (f *folder) installIntentKey(name string) string {
	return f.installIntentPrefix() + base64.RawURLEncoding.EncodeToString([]byte(name))
}

func (f *folder) recordInstallIntent(target, basis protocol.FileInfo, hasBasis bool, temp string) (string, error) {
	key := f.installIntentKey(target.Name)
	data, err := json.Marshal(installIntent{Target: target, Basis: basis, HasBasis: hasBasis, Temp: temp})
	if err != nil {
		return "", err
	}
	if err := f.db.PutKV(key, data); err != nil {
		return "", fmt.Errorf("recording installation intent: %w", err)
	}
	return key, nil
}

func (f *folder) hasInstallIntents() (bool, error) {
	it, errFn := f.db.PrefixKV(f.installIntentPrefix())
	found := false
	for range it {
		found = true
		break
	}
	return found, errFn()
}

// Read one record at a time, releasing the SQLite iterator before writing.
// Ordinary scans and pulls only do an empty prefix lookup in the common case.
func (f *folder) recoverInstallIntents(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var entry db.KeyValue
		it, errFn := f.db.PrefixKV(f.installIntentPrefix())
		for item := range it {
			entry = item
			break
		}
		if err := errFn(); err != nil {
			return err
		}
		if entry.Key == "" {
			return nil
		}
		var intent installIntent
		if err := json.Unmarshal(entry.Value, &intent); err != nil {
			return fmt.Errorf("decoding installation intent: %w", err)
		}
		if intent.Target.Name == "" || entry.Key != f.installIntentKey(intent.Target.Name) ||
			intent.Temp != fs.TempName(intent.Target.Name) {
			return errors.New("invalid installation intent")
		}
		if err := f.ioLimiter.TakeWithContext(ctx, 1); err != nil {
			return err
		}
		err := f.recoverInstallIntent(ctx, entry.Key, intent)
		f.ioLimiter.Give(1)
		if err != nil {
			return fmt.Errorf("reconciling installed file %q: %w", intent.Target.Name, err)
		}
	}
}

func sameInstallGeneration(a, b protocol.FileInfo) bool {
	// SQLite computes BlocksHash on Update. Compare the canonical value,
	// not the representation supplied by the sender.
	if len(a.Blocks) > 0 {
		a.BlocksHash = protocol.BlocksHash(a.Blocks)
	}
	if len(b.Blocks) > 0 {
		b.BlocksHash = protocol.BlocksHash(b.Blocks)
	}
	return samePullGeneration(a, b)
}

func (f *folder) recoverInstallIntent(ctx context.Context, key string, intent installIntent) error {
	target := intent.Target
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, target.Name)
	if err != nil {
		return err
	}
	if ok && sameInstallGeneration(local, target) {
		// Update may have committed even though the caller saw an error.
		// Publish the existing sequence, never write the version a second time.
		seq, err := f.db.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
		if err != nil {
			return err
		}
		f.publishIndexNotification([]string{target.Name}, seq)
		return f.db.DeleteKV(key)
	}
	if ok != intent.HasBasis || (ok && !sameInstallGeneration(local, intent.Basis)) {
		return errors.New("local index generation changed; manual reconciliation required")
	}

	// The verified target must match both the strong blocks and the
	// applicable metadata. Encrypted data has opaque tokens, not SHA-256;
	// fail closed rather than try to hash it as plaintext.
	if len(target.Encrypted) > 0 || target.Type != protocol.FileInfoTypeFile {
		return errors.New("unconfirmed non-plaintext installation; manual reconciliation required")
	}
	matches, err := f.matchesInstallFile(ctx, target)
	if err != nil {
		return err
	}
	if matches {
		committed, err := f.updateLocalsFromPullingResult([]protocol.FileInfo{target})
		if !committed || err != nil {
			return err
		}
		return f.db.DeleteKV(key)
	}

	// A verified old file (e.g. successful D2 rollback) can safely be
	// retried. For an originally absent destination, require retained temp
	// before treating absence as an aborted installation.
	if intent.HasBasis && !intent.Basis.IsDeleted() && intent.Basis.Type == protocol.FileInfoTypeFile {
		matches, err := f.matchesInstallFile(ctx, intent.Basis)
		if err != nil {
			return err
		}
		if matches {
			return f.db.DeleteKV(key)
		}
	} else if !intent.HasBasis || intent.Basis.IsDeleted() {
		if _, err := f.mtimefs.Lstat(target.Name); fs.IsNotExist(err) {
			if info, err := f.mtimefs.Lstat(intent.Temp); err == nil && info.IsRegular() {
				return f.db.DeleteKV(key)
			}
		}
	}
	return errors.New("installation state ambiguous; retained intent blocks scan and pull")
}

func (f *folder) matchesInstallFile(ctx context.Context, expected protocol.FileInfo) (bool, error) {
	info, err := f.mtimefs.Lstat(expected.Name)
	if fs.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsRegular() || info.Size() != expected.Size {
		return false, nil
	}
	actual, err := scanner.CreateFileInfo(info, expected.Name, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
	if err != nil {
		return false, err
	}
	if !expected.IsEquivalentOptional(actual, protocol.FileInfoComparison{
		ModTimeWindow:   f.modTimeWindow,
		IgnorePerms:     f.IgnorePerms,
		IgnoreBlocks:    true,
		IgnoreFlags:     protocol.LocalAllFlags,
		IgnoreOwnership: !f.SyncOwnership,
		IgnoreXattrs:    !f.SyncXattrs,
	}) {
		return false, nil
	}
	blocks, snapshot, err := scanner.HashTemporaryFile(ctx, f.ID, f.mtimefs, expected.Name, expected.BlockSize(), nil)
	if err != nil {
		return false, err
	}
	if snapshot == nil || !sameTempSnapshot(f.mtimefs, info, snapshot) {
		return false, errors.New("file changed during installation recovery")
	}
	if err := checkTempSnapshot(f.mtimefs, expected.Name, snapshot); err != nil {
		return false, err
	}
	if expected.Size == 0 && len(expected.Blocks) == 0 {
		return true, nil
	}
	if len(blocks) != len(expected.Blocks) {
		return false, nil
	}
	for i, block := range blocks {
		if block.Size != expected.Blocks[i].Size || !bytes.Equal(block.Hash, expected.Blocks[i].Hash) {
			return false, nil
		}
	}
	return true, nil
}
