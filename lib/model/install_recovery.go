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
	"strings"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/versioner"
)

// The existing KV table stores only unresolved regular-file installations.
// No BEP or SQLite schema changes are necessary. A record is written before
// moving the old file and removed only after a confirmed index update or
// verified rollback. A crash can leave a record, not a fabricated tombstone.
type installIntent struct {
	AttemptID    uint64 `json:",omitempty"`
	AttemptEpoch string `json:",omitempty"`
	Target       protocol.FileInfo
	Basis        protocol.FileInfo
	HasBasis     bool
	Temp         string
	Transition   *installTypeTransition `json:",omitempty"`
	PreparedID   string                 `json:",omitempty"`
	Rename       *installCaseRename     `json:",omitempty"`
	Preserved    *installPreservedBasis `json:",omitempty"`
}

// installPreservedBasis records the exact destination of a displaced old
// regular file before archive/conflict handling changes the working path.
// SourceID proves a same-volume move; the indexed SHA list also verifies
// copies and detects substitution. A pre-existing archive is not proof.
type installPreservedBasis struct {
	Conflict   bool
	Path       string
	URI        string
	Type       fs.FilesystemType
	At         time.Time
	SourceID   string
	PreviousID string
	ArchiveID  string `json:",omitempty"`
}

// installCaseRename records both index generations and, when applicable,
// the exact archive location of a verified plaintext source.
type installCaseRename struct {
	SourceBasis   protocol.FileInfo
	SourceDeleted protocol.FileInfo
	Archive       *installRenameArchive `json:",omitempty"`
}

type installRenameArchive struct {
	SourceID    string
	Path        string
	URI         string
	Type        fs.FilesystemType
	At          time.Time
	CopyPending bool `json:",omitempty"`
}

// Recorded before removing a non-regular basis. The identities distinguish
// the original directory/link, a prepared temporary, and an unrelated item.
type installTypeTransition struct {
	BasisID  string
	TempID   string
	Children []installDependentChild `json:",omitempty"`
}

func (f *folder) installIntentPrefix() string {
	return "rh-install/v1/" + base64.RawURLEncoding.EncodeToString([]byte(f.folderID)) + "/"
}

func (f *folder) installIntentKey(name string) string {
	return f.installIntentPrefix() + base64.RawURLEncoding.EncodeToString([]byte(name))
}

func (f *folder) recordInstallIntent(target, basis protocol.FileInfo, hasBasis bool, temp string, transition ...*installTypeTransition) (string, error) {
	intent := installIntent{Target: target, Basis: basis, HasBasis: hasBasis, Temp: temp}
	if len(transition) != 0 {
		intent.Transition = transition[0]
	}
	return f.persistInstallIntent(intent)
}

func (f *folder) persistInstallIntent(intent installIntent) (string, error) {
	key := f.installIntentKey(intent.Target.Name)
	data, err := json.Marshal(intent)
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
		release, err := f.ioLimiter.AcquireWithContext(ctx, 1)
		if err != nil {
			return err
		}
		err = func() error {
			defer release()
			defer f.lockSourceMutation()()
			return f.recoverInstallIntent(ctx, entry.Key, intent)
		}()
		if err != nil {
			return fmt.Errorf("reconciling installed file %q: %w", intent.Target.Name, err)
		}
	}
}

// Recovery resolves durable installation state, not a second transfer.
// The original attempt's usage counters must never be replayed: a commit
// with a failed notification or journal deletion may already be counted.
func (f *folder) completeInstallRecovery(key string, intent installIntent, status string) error {
	if status == "recovered_committed" && intent.Preserved != nil && !intent.Preserved.Conflict {
		if err := f.recordReplacementCleanup(intent.Target.Name); err != nil {
			return err
		}
	}
	if err := f.db.DeleteKV(key); err != nil {
		return err
	}
	if intent.AttemptID != 0 && intent.AttemptEpoch != "" {
		data := map[string]any{
			"folder": f.folderID, "item": intent.Target.Name, "attemptID": intent.AttemptID,
			"attemptEpoch": intent.AttemptEpoch, "indexStatus": status, "recovery": true,
			"accountingReplayed": false,
		}
		if intent.Rename != nil {
			data["from"] = intent.Rename.SourceBasis.Name
		}
		f.evLogger.Log(events.ItemIndexResult, data)
		f.sl.Info("File index recovery result", "file", intent.Target.Name, "attemptID", intent.AttemptID,
			"attemptEpoch", intent.AttemptEpoch, "indexStatus", status, "accountingReplayed", false)
	}
	return nil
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
	if intent.Rename != nil {
		return f.recoverCaseRename(ctx, key, intent)
	}
	target := intent.Target
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, target.Name)
	if err != nil {
		return err
	}
	if ok && sameInstallGeneration(local, target) {
		// Update may have committed even though the caller saw an error.
		// Publish the existing sequence, never write the version a second time.
		if err := f.notifyRecoveredIndex(local); err != nil {
			return err
		}
		return f.completeInstallRecovery(key, intent, "recovered_committed")
	}
	if ok != intent.HasBasis || (ok && !sameInstallGeneration(local, intent.Basis)) {
		return errors.New("local index generation changed; manual reconciliation required")
	}

	if intent.Transition != nil {
		return f.recoverTypeTransition(ctx, key, intent)
	}

	if intent.Preserved != nil {
		return f.recoverPreservedBasis(ctx, key, intent)
	}

	// The verified target must match both the strong blocks and the
	// applicable metadata. Encrypted data has opaque tokens, not SHA-256;
	// fail closed rather than try to hash it as plaintext.
	if len(target.Encrypted) > 0 || target.Type != protocol.FileInfoTypeFile {
		return errors.New("unconfirmed non-plaintext installation; manual reconciliation required")
	}
	matches, err := f.matchesInstalledTarget(ctx, intent)
	if err != nil {
		return err
	}
	if matches {
		committed, err := f.updateLocalsFromPullingResult([]protocol.FileInfo{target})
		if !committed || err != nil {
			return err
		}
		return f.completeInstallRecovery(key, intent, "recovered_committed")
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
			return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
		}
	} else if !intent.HasBasis || intent.Basis.IsDeleted() {
		if _, err := f.mtimefs.Lstat(target.Name); fs.IsNotExist(err) {
			if info, err := f.mtimefs.Lstat(intent.Temp); err == nil && info.IsRegular() {
				return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
			}
		}
	}
	return errors.New("installation state ambiguous; retained intent blocks scan and pull")
}

// Recover an interrupted ordinary archive/conflict replacement. Preserve
// all objects on an uncertain path; never infer success from a filename.
func (f *folder) recoverPreservedBasis(ctx context.Context, key string, intent installIntent) error {
	p, basis, target := intent.Preserved, intent.Basis, intent.Target
	if !intent.HasBasis || basis.IsDeleted() || basis.IsInvalid() || basis.Type != protocol.FileInfoTypeFile ||
		len(basis.Encrypted) != 0 || len(target.Encrypted) != 0 || intent.PreparedID == "" ||
		p.SourceID == "" || p.Path == "" || p.Path == target.Name && p.Conflict {
		return errors.New("invalid preserved basis intent")
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(target.Name)); err != nil {
		return err
	}
	// An intact original under its original identity means the destructive
	// step was not performed or was already rolled back.
	info, err := f.mtimefs.Lstat(target.Name)
	if err == nil {
		id, err := fs.InstallObjectIdentity(f.mtimefs, target.Name, info)
		if err != nil {
			return err
		}
		if id == p.SourceID {
			matches, err := f.matchesInstallFile(ctx, basis)
			if err != nil {
				return err
			}
			if !matches {
				return errors.New("preserved basis rollback contents changed")
			}
			return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
		}
		if id != intent.PreparedID {
			return errors.New("preserved basis recovery: unrelated destination retained")
		}
	} else if !fs.IsNotExist(err) {
		return err
	}
	archiveFS := f.mtimefs
	if p.Conflict {
		if p.URI != archiveFS.URI() || p.Type != archiveFS.Type() ||
			filepath.Dir(p.Path) != filepath.Dir(target.Name) || !isConflict(p.Path) {
			return errors.New("conflict preservation location changed")
		}
	} else {
		if f.versioner == nil {
			return errors.New("versioner missing during preserved basis recovery")
		}
		var path string
		var err error
		archiveFS, path, err = versioner.ReplacementArchiveLocation(f.versioner, basis.Name, p.At)
		if err != nil {
			return err
		}
		if path != p.Path || archiveFS.URI() != p.URI || archiveFS.Type() != p.Type {
			return errors.New("preserved archive location changed")
		}
	}
	if err := osutil.TraversesSymlink(archiveFS, filepath.Dir(p.Path)); err != nil {
		return err
	}
	archiveInfo, err := verifyCaseRenameContent(ctx, f.ID, archiveFS, p.Path, basis)
	if err != nil {
		return fmt.Errorf("preserved old file unconfirmed: %w", err)
	}
	archiveID, err := fs.InstallObjectIdentity(archiveFS, p.Path, archiveInfo)
	if err != nil {
		return err
	}
	// The post-archive receipt identifies an actual copy, including a
	// cross-volume copy. If the process exited before that receipt,
	// only the original object identity proves a completed move.
	expectedArchiveID := p.ArchiveID
	if expectedArchiveID == "" {
		expectedArchiveID = p.SourceID
	}
	if archiveID != expectedArchiveID || p.Conflict && archiveID != p.SourceID ||
		p.PreviousID != "" && archiveID == p.PreviousID && archiveID != p.SourceID {
		return errors.New("preserved old object identity unconfirmed")
	}
	if info == nil {
		// The old file is proven preserved and the original name absent.
		// Verify the prepared target again before completing this move.
		if err := f.checkInstallObject(intent.Temp, intent.PreparedID); err != nil {
			return err
		}
		prepared, err := verifyCaseRenameContent(ctx, f.ID, f.mtimefs, intent.Temp, target)
		if err != nil {
			return err
		}
		if err := f.checkInstallObject(intent.Temp, intent.PreparedID); err != nil {
			return err
		}
		if err := checkTempSnapshot(f.mtimefs, intent.Temp, prepared); err != nil {
			return err
		}
		if err := checkTempSnapshot(archiveFS, p.Path, archiveInfo); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		receiver := &sendReceiveFolder{folder: f}
		if err := receiver.renameForInstallation(intent.Temp, target.Name, nil); err != nil {
			return err
		}
	}
	matches, err := f.matchesInstalledTarget(ctx, intent)
	if err != nil {
		return err
	}
	if !matches {
		return errors.New("preserved basis recovery: installed target unconfirmed")
	}
	committed, err := f.updateLocalsFromPullingResult([]protocol.FileInfo{target})
	if !committed || err != nil {
		return err
	}
	if p.Conflict {
		f.ScheduleScan()
	}
	return f.completeInstallRecovery(key, intent, "recovered_committed")
}

// Recovery must see the exact spelling, not merely the same path on a
// case-insensitive filesystem. Only the other recorded spelling is allowed
// as a case conflict; all other lookup errors are ambiguous.
func (f *folder) caseRenameStat(name, other string) (fs.FileInfo, error) {
	info, err := f.mtimefs.Lstat(name)
	var conflict *fs.CaseConflictError
	if fs.IsNotExist(err) || (other != "" && errors.As(err, &conflict) && conflict.Real == other) {
		return nil, nil
	}
	return info, err
}

func (f *folder) recoverCaseRename(ctx context.Context, key string, intent installIntent) error {
	r := intent.Rename
	source, target := r.SourceBasis.Name, intent.Target.Name
	if source == "" || source == target || !strings.EqualFold(source, target) ||
		filepath.Dir(source) != filepath.Dir(target) || r.SourceDeleted.Name != source ||
		!r.SourceDeleted.IsDeleted() || r.SourceBasis.IsDeleted() || r.SourceBasis.IsInvalid() ||
		r.SourceBasis.Type != protocol.FileInfoTypeFile || intent.Target.Type != protocol.FileInfoTypeFile ||
		intent.Target.IsDeleted() || intent.Target.IsInvalid() || len(intent.Target.Encrypted) != 0 ||
		(intent.PreparedID == "" && (r.Archive == nil || !r.Archive.CopyPending)) ||
		intent.Transition != nil || (intent.HasBasis && !intent.Basis.IsDeleted()) {
		return errors.New("invalid case-only rename intent")
	}
	// A new runner can share the old case cache in this process.
	// Re-read actual directory spellings before inferring durable phases.
	fs.InvalidateCaseCache(f.mtimefs)
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(source)); err != nil {
		return err
	}
	src, srcOK, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	if err != nil {
		return err
	}
	dst, dstOK, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, target)
	if err != nil {
		return err
	}
	srcDone := srcOK && sameInstallGeneration(src, r.SourceDeleted)
	dstDone := dstOK && sameInstallGeneration(dst, intent.Target)
	if (!srcDone && (!srcOK || !sameInstallGeneration(src, r.SourceBasis))) ||
		(!dstDone && (dstOK != intent.HasBasis || (dstOK && !sameInstallGeneration(dst, intent.Basis)))) {
		return errors.New("case-only rename index generation changed")
	}
	old, err := f.caseRenameStat(source, target)
	if err != nil {
		return err
	}
	final, err := f.caseRenameStat(target, source)
	if err != nil {
		return err
	}
	tmp, err := f.caseRenameStat(intent.Temp, "")
	if err != nil {
		return err
	}
	if old != nil {
		if final != nil || (tmp != nil && r.Archive == nil) || srcDone || dstDone {
			return errors.New("ambiguous original case-only rename object")
		}
		sourceID := intent.PreparedID
		if r.Archive != nil {
			sourceID = r.Archive.SourceID
		}
		if err := f.checkInstallObject(source, sourceID); err != nil {
			return err
		}
		matches, err := f.matchesInstallFile(ctx, r.SourceBasis)
		if err != nil {
			return err
		}
		if !matches {
			return errors.New("case-only rename original content changed")
		}
		if tmp != nil {
			if intent.PreparedID == "" {
				return errors.New("case-only rename temporary identity not recorded; retained for reconciliation")
			}
			if err := f.checkInstallObject(intent.Temp, intent.PreparedID); err != nil {
				return err
			}
			if err := inWritableDir(f.mtimefs.Remove, f.mtimefs, intent.Temp, f.IgnorePerms); err != nil {
				return err
			}
		}
		return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
	}
	if r.Archive != nil {
		if r.Archive.CopyPending {
			return errors.New("case-only rename source absent before copy confirmation")
		}
		archiveFS, archivePath, err := versioner.ReplacementArchiveLocation(f.versioner, source, r.Archive.At)
		if err != nil {
			return err
		}
		if archivePath != r.Archive.Path || archiveFS.URI() != r.Archive.URI || archiveFS.Type() != r.Archive.Type {
			return errors.New("case-only rename archive location changed")
		}
		if _, err := verifyCaseRenameContent(ctx, f.ID, archiveFS, archivePath, r.SourceBasis); err != nil {
			return fmt.Errorf("case-only rename archive unconfirmed: %w", err)
		}
	}
	if tmp != nil {
		if final != nil || srcDone || dstDone {
			return errors.New("ambiguous temporary case-only rename object")
		}
		if err := f.checkInstallObject(intent.Temp, intent.PreparedID); err != nil {
			return err
		}
		// Use the normal metadata and install path, but keep publication
		// private until both recorded index generations are reconciled.
		receiver := &sendReceiveFolder{folder: f}
		snapshot, err := receiver.verifyRenameContent(ctx, intent.Temp, intent.Target)
		if err != nil {
			return err
		}
		jobs := make(chan dbUpdateJob, 1)
		scans := make(chan string, 1)
		if err := receiver.performFinishSourceLocked(intent.Target, intent.Basis, intent.HasBasis, intent.Temp, jobs, scans, nil, nil, snapshot); err != nil {
			return err
		}
	}
	matches, err := f.matchesInstalledTarget(ctx, intent)
	if err != nil {
		return err
	}
	if !matches {
		return errors.New("case-only rename target identity or contents unconfirmed")
	}
	var pending []protocol.FileInfo
	if !dstDone {
		pending = append(pending, intent.Target)
	}
	if !srcDone {
		pending = append(pending, r.SourceDeleted)
	}
	if len(pending) > 0 {
		committed, err := f.updateLocalsFromPullingResult(pending)
		if !committed || err != nil {
			return err
		}
	} else {
		// The higher sequence covers both committed names.
		if src.Sequence > dst.Sequence {
			dst = src
		}
		if err := f.notifyRecoveredIndex(dst); err != nil {
			return err
		}
	}
	return f.completeInstallRecovery(key, intent, "recovered_committed")
}

func (f *folder) checkInstallObject(name, expected string) error {
	info, err := f.mtimefs.Lstat(name)
	if err != nil {
		return err
	}
	id, err := fs.InstallObjectIdentity(f.mtimefs, name, info)
	if err != nil {
		return err
	}
	if expected == "" || id != expected {
		return errors.New("installation object identity changed")
	}
	return nil
}

func (f *folder) recoverTypeTransition(ctx context.Context, key string, intent installIntent) error {
	target, basis, transition := intent.Target, intent.Basis, intent.Transition
	if !intent.HasBasis || basis.IsDeleted() || basis.IsInvalid() ||
		(!basis.IsDirectory() && !basis.IsSymlink()) ||
		transition.BasisID == "" || transition.TempID == "" || transition.BasisID == transition.TempID {
		return errors.New("invalid type transition intent")
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(target.Name)); err != nil {
		return err
	}
	stat, err := f.mtimefs.Lstat(target.Name)
	if len(transition.Children) > 0 {
		untouched, staleErr := f.staleUntouchedDirectoryPlan(ctx, intent)
		if staleErr != nil {
			return staleErr
		}
		if untouched {
			f.SchedulePull()
			f.ScheduleScan()
			return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
		}
		// The prepared file is the durable replacement for the explicitly
		// recorded descendants. A restart must complete or retain that
		// decision, not discard the journal while children may be missing.
		if err := f.removeDirectoryDependencies(ctx, intent, func(deleted protocol.FileInfo) error {
			committed, err := f.updateLocalsFromPullingResult([]protocol.FileInfo{deleted})
			if !committed && err == nil {
				return errors.New("dependent child deletion not committed")
			}
			return err
		}); err != nil {
			return err
		}
		if err == nil && stat.IsDir() {
			if err := f.checkInstallObject(target.Name, transition.BasisID); err != nil {
				return err
			}
			// Remove only an empty directory; never recurse into an
			// unrecorded or newly appeared object.
			if err := inWritableDir(f.mtimefs.Remove, f.mtimefs, target.Name, f.IgnorePerms); err != nil {
				return err
			}
			stat, err = f.mtimefs.Lstat(target.Name)
			if !fs.IsNotExist(err) {
				return errors.New("directory dependency basis removal not confirmed")
			}
		}
	}
	if err == nil && (stat.IsDir() || stat.IsSymlink()) {
		// A known original non-regular object is still present. Nothing
		// was installed at its name. Retry normally, preserving the temp
		// and all unapproved children; do not publish a new local version.
		if err := f.checkInstallObject(target.Name, transition.BasisID); err != nil {
			return err
		}
		actual, err := scanner.CreateFileInfo(stat, target.Name, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
		if err != nil {
			return err
		}
		if !basis.IsEquivalentOptional(actual, protocol.FileInfoComparison{
			ModTimeWindow: f.modTimeWindow, IgnorePerms: f.IgnorePerms,
			IgnoreBlocks: true, IgnoreFlags: protocol.LocalAllFlags,
			IgnoreOwnership: !f.SyncOwnership, IgnoreXattrs: !f.SyncXattrs,
		}) {
			return errors.New("installation basis metadata changed")
		}
		if err := f.checkInstallObject(intent.Temp, transition.TempID); err != nil {
			return err
		}
		return f.completeInstallRecovery(key, intent, "recovered_rolled_back")
	}
	if err != nil && !fs.IsNotExist(err) {
		return err
	}
	// Never guess the strong content of an encrypted file.
	if len(target.Encrypted) > 0 || target.Type != protocol.FileInfoTypeFile {
		return errors.New("unconfirmed non-plaintext type transition")
	}
	if fs.IsNotExist(err) {
		// The directory/link was removed but the new file was not moved.
		// Do not clear the record and expose absence to the scanner.
		// Verify the actual temp, then finish this same installation.
		if err := f.checkInstallObject(intent.Temp, transition.TempID); err != nil {
			return err
		}
		tmp, err := f.mtimefs.Lstat(intent.Temp)
		if err != nil {
			return err
		}
		prepared := target
		prepared.Name = intent.Temp
		prepared.ModifiedS = tmp.ModTime().Unix()
		prepared.ModifiedNs = int32(tmp.ModTime().Nanosecond())
		matches, err := f.matchesInstallFile(ctx, prepared)
		if err != nil {
			return err
		}
		if !matches {
			return errors.New("replacement temporary does not match target")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.checkInstallObject(intent.Temp, transition.TempID); err != nil {
			return err
		}
		if err := checkTempSnapshot(f.mtimefs, intent.Temp, tmp); err != nil {
			return err
		}
		if _, err := f.mtimefs.Lstat(target.Name); !fs.IsNotExist(err) {
			return errors.New("installation destination is no longer absent")
		}
		if err := inWritableDir(func(name string) error {
			return f.mtimefs.Rename(intent.Temp, name)
		}, f.mtimefs, target.Name, f.IgnorePerms); err != nil {
			return err
		}
		if err := f.checkInstallObject(target.Name, transition.TempID); err != nil {
			return err
		}
	}
	if err := f.checkInstallObject(target.Name, transition.TempID); err != nil {
		return err
	}
	matches, err := f.matchesInstalledTarget(ctx, intent)
	if err != nil {
		return err
	}
	if !matches {
		return errors.New("installed type transition does not match target")
	}
	committed, err := f.updateLocalsFromPullingResult([]protocol.FileInfo{target})
	if !committed || err != nil {
		return err
	}
	return f.completeInstallRecovery(key, intent, "recovered_committed")
}

// A timestamp may still be the temporary object's physical timestamp
// after rename. Repair only the recorded prepared object at its final
// name, after verifying every strong block and all other metadata.
// Older intents without identity retain the original strict check.
func (f *folder) matchesInstalledTarget(ctx context.Context, intent installIntent) (bool, error) {
	target := intent.Target
	id := intent.PreparedID
	if intent.Transition != nil {
		id = intent.Transition.TempID
	}
	if id == "" {
		return f.matchesInstallFile(ctx, target)
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(target.Name)); err != nil {
		return false, err
	}
	info, err := f.mtimefs.Lstat(target.Name)
	if fs.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsRegular() {
		return false, nil
	}
	actualID, err := fs.InstallObjectIdentity(f.mtimefs, target.Name, info)
	if err != nil {
		return false, err
	}
	if actualID != id {
		return false, nil
	}
	// A prepared object still at its temp name is not an installed object.
	if _, err := f.mtimefs.Lstat(intent.Temp); !fs.IsNotExist(err) {
		if err == nil {
			return false, errors.New("installation temporary still exists")
		}
		return false, err
	}
	prepared := target
	prepared.ModifiedS = info.ModTime().Unix()
	prepared.ModifiedNs = int32(info.ModTime().Nanosecond())
	matches, err := f.matchesInstallFile(ctx, prepared)
	if err != nil || !matches {
		return matches, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := f.checkInstallObject(target.Name, id); err != nil {
		return false, err
	}
	if err := checkTempSnapshot(f.mtimefs, target.Name, info); err != nil {
		return false, err
	}
	if !protocol.ModTimeEqual(info.ModTime(), target.ModTime(), f.modTimeWindow) {
		if err := f.setInstalledMtime(target); err != nil {
			return false, err
		}
	}
	if err := f.checkInstallObject(target.Name, id); err != nil {
		return false, err
	}
	return true, nil
}

// mtimeFS can represent an unrepresentable timestamp via SQLite. Verify
// the effective timestamp, including the mapping, before publishing.
func (f *folder) setInstalledMtime(target protocol.FileInfo) error {
	if err := f.mtimefs.Chtimes(target.Name, target.ModTime(), target.ModTime()); err != nil {
		return err
	}
	info, err := f.mtimefs.Lstat(target.Name)
	if err != nil {
		return err
	}
	if !info.IsRegular() || !protocol.ModTimeEqual(info.ModTime(), target.ModTime(), f.modTimeWindow) {
		return errors.New("installed timestamp not confirmed")
	}
	return nil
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
