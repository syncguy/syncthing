// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/versioner"
)

// A and B have the same indexed BlocksHash but the actual A was changed
// without a detectable metadata change. The ordinary copier must reject
// its bytes, and a failed network pull must not allow deferred deletion.
func TestPullRenameVerifiedFallback(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	f.WeakHashMinSizeMiB = 0
	f.BlockIndexing = true
	const source, destination = "old-image", "new-image"
	expected, modified := []byte("old!"), []byte("bad!")
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.BlocksHash) == 0 {
		t.Fatal("missing source block index")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	conn := addFakeConn(m, device1, f.ID)
	target := basis
	target.Name = destination
	target.Version = protocol.Vector{}.Update(device1.Short())
	target.Sequence = 2
	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	deleted.Sequence = 1
	must(t, m.Index(conn, &protocol.Index{Folder: f.ID, Files: []protocol.FileInfo{deleted, target}}))

	fail := errors.New("injected network failure")
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return nil, fail
	})
	scans := make(chan string, 32)
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, source, modified))
	if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) {
		t.Fatalf("unverified target installed: %v", err)
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || !sameInstallGeneration(local, basis) {
		t.Fatal("deferred deletion lost source index")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("failed block transfer began installation")
	}
	if conn.RequestCallCount() == 0 {
		t.Fatal("ordinary verified transfer did not request replacement bytes")
	}
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return expected, nil
	})
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, destination, expected))
	must(t, equalContents(f.mtimefs, source, modified))
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("verified target not committed")
	}
	// Restore the indexed source generation so ordinary deletion has
	// the original basis. Concurrent external writers are stage 6.
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	if _, err := f.mtimefs.Lstat(source); !fs.IsNotExist(err) {
		t.Fatalf("confirmed target did not unblock source deletion: %v", err)
	}
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || !local.IsDeleted() {
		t.Fatal("missing source tombstone")
	}
	must(t, equalContents(f.mtimefs, destination, expected))
}

func TestAudit048RenameRetainsModifiedSource(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	f.WeakHashMinSizeMiB = 0
	f.BlockIndexing = true
	const source, destination = "old-image", "new-image"
	expected, modified := []byte("old!"), []byte("bad!")
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.BlocksHash) == 0 {
		t.Fatal("missing source block index")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	conn := addFakeConn(m, device1, f.ID)
	target := basis
	target.Name = destination
	target.Version = protocol.Vector{}.Update(device1.Short())
	target.Sequence = 2
	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	deleted.Sequence = 1
	must(t, m.Index(conn, &protocol.Index{Folder: f.ID, Files: []protocol.FileInfo{deleted, target}}))

	fail := errors.New("injected network failure")
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return nil, fail
	})
	scans := make(chan string, 32)
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, source, modified))
	if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) {
		t.Fatalf("unverified target installed: %v", err)
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || !sameInstallGeneration(local, basis) {
		t.Fatal("deferred deletion lost source index")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("failed block transfer began installation")
	}
	if conn.RequestCallCount() == 0 {
		t.Fatal("ordinary verified transfer did not request replacement bytes")
	}
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return expected, nil
	})
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, destination, expected))
	must(t, equalContents(f.mtimefs, source, modified))
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("verified target not committed")
	}
	// Continue the actual pull without restoring old indexed bytes.
	for i := 0; i < 3; i++ {
		_, err = f.pullerIteration(t.Context(), scans)
		must(t, err)
	}
	must(t, equalContents(f.mtimefs, destination, expected))
	retained := equalContents(f.mtimefs, source, modified) == nil
	for _, name := range existingConflicts(source, f.mtimefs) {
		if equalContents(f.mtimefs, name, modified) == nil {
			retained = true
		}
	}
	if !retained {
		t.Fatal("048-2: verified destination installed but locally modified source bytes lost")
	}
	pending, err = f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("048-2: installation left pending intent")
	}
}

// The old case-only shortcut trusted the index even when the actual
// source had changed without a detectable size or timestamp change.
func TestPullCaseOnlyRenameRejectsChangedSource(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	const source, destination = "old-image", "OLD-IMAGE"
	expected, modified := []byte("old!"), []byte("bad!")
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.Blocks) == 0 {
		t.Fatal("missing indexed source")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	target := basis
	target.Name = destination
	target.Version = basis.Version.Copy().Update(device1.Short())
	jobs := make(chan dbUpdateJob, 4)
	scans := make(chan string, 32)
	err = f.renameFile(t.Context(), basis, deleted, target, jobs, scans)
	if !errors.Is(err, errModified) {
		t.Fatalf("case-only rename accepted source bytes that do not match SHA-256 or returned unrelated error: %v", err)
	}
	must(t, equalContents(f.mtimefs, source, modified))
	if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) && !fs.IsErrCaseConflict(err) {
		t.Fatalf("unexpected destination after rejected rename: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatal("rejected rename submitted index jobs")
	}
}

type caseRenameJournalFaultDB struct {
	db.DB
	fault  error
	calls  int
	failAt int
}

func (d *caseRenameJournalFaultDB) PutKV(key string, val []byte) error {
	if strings.HasPrefix(key, "rh-install/v1/") {
		d.calls++
		if d.calls == d.failAt {
			return d.fault
		}
	}
	return d.DB.PutKV(key, val)
}

type caseRenameCrashFS struct {
	fs.Filesystem
	from, to string
	fault    error
}

func (f *caseRenameCrashFS) Rename(from, to string) error {
	if from == f.from && to == f.to {
		return f.fault
	}
	return f.Filesystem.Rename(from, to)
}

type caseRenameSecondUpdateFaultDB struct {
	db.DB
	calls int
	fault error
}

func (d *caseRenameSecondUpdateFaultDB) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	d.calls++
	if d.calls == 2 {
		return d.fault
	}
	return d.DB.Update(folder, device, files, opts...)
}

// Use native paths and a reopened SQLite database. Linux exercises the
// same two-spelling state machine, Windows additionally exercises aliasing.
func TestPullCaseOnlyRenameRecovery(t *testing.T) {
	modes := []string{"before-move", "temporary", "mtime", "before-update", "after-update", "partial-index", "partial-updater", "wrong-bytes"}
	for _, prefix := range []string{"versioned-", "staggered-", "trashcan-"} {
		for _, mode := range []string{"temporary", "mtime", "before-update", "after-update", "partial-index", "wrong-bytes", "missing-archive", "before-journal", "copy-id-journal", "copy-ready-journal", "copy-created-no-id", "copy-created-with-id", "copy-source-missing", "copy-foreign-object"} {
			modes = append(modes, prefix+mode)
		}
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			versionerType := ""
			for _, prefix := range []string{"versioned-", "staggered-", "trashcan-"} {
				if strings.HasPrefix(mode, prefix) {
					versionerType = strings.TrimSuffix(prefix, "-")
					mode = strings.TrimPrefix(mode, prefix)
					break
				}
			}
			if versionerType == "versioned" {
				versionerType = "simple"
			}
			versioned := versionerType != ""
			m, f := setupSendReceiveFolder(t)
			t.Cleanup(m.evCancel)
			cfg := f.FolderConfiguration
			cfg.FilesystemType = config.FilesystemTypeBasic
			cfg.Path = t.TempDir()
			cfg.IgnorePerms = true
			cfg.WeakHashMinSizeMiB = 0
			if versioned {
				cfg.Versioning.Type = versionerType
				cfg.Versioning.Params = map[string]string{"keep": "5"}
				v, err := versioner.New(cfg)
				must(t, err)
				f.versioner = v
			}
			f.FolderConfiguration = cfg
			f.ignores = ignore.New(cfg.Filesystem())
			dbPath := t.TempDir()
			database, err := sqlite.Open(dbPath)
			must(t, err)
			defer func() { must(t, database.Close()) }()
			attach := func() {
				f.db = database
				m.sdb = database
				f.mtimefs = cfg.Filesystem(fs.NewMtimeOption(database, cfg.ID))
			}
			attach()
			const source, destination = "old-image", "OLD-IMAGE"
			temp := fs.TempName(destination)
			payload := []byte("data")
			writeFile(t, f.mtimefs, source, payload)
			info, err := f.mtimefs.Lstat(source)
			must(t, err)
			basis, err := scanner.CreateFileInfo(info, source, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			hash := sha256.Sum256(payload)
			basis.RawBlockSize = protocol.MinBlockSize
			basis.Blocks = []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}}
			basis.Version = protocol.Vector{}.Update(myID.Short())
			must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
			basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
			must(t, err)
			if !ok {
				t.Fatal("missing source")
			}
			deleted := basis
			deleted.Version = basis.Version.Copy()
			deleted.SetDeleted(device1.Short())
			target := basis
			target.Name = destination
			target.Version = basis.Version.Copy().Update(device1.Short())
			target.ModifiedS -= 3600
			jobs := make(chan dbUpdateJob, 4)
			scans := make(chan string, 32)
			fault := errors.New("injected case rename interruption")
			journalFault := &caseRenameJournalFaultDB{DB: database, fault: fault}
			switch mode {
			case "before-journal":
				journalFault.failAt = 1
			case "copy-id-journal":
				journalFault.failAt = 2
			case "copy-ready-journal":
				journalFault.failAt = 3
			}
			if journalFault.failAt != 0 {
				f.db = journalFault
			}
			switch mode {
			case "before-move":
				f.mtimefs = &caseRenameCrashFS{Filesystem: f.mtimefs, from: source, to: temp, fault: fault}
			case "temporary":
				f.mtimefs = &caseRenameCrashFS{Filesystem: f.mtimefs, from: temp, to: destination, fault: fault}
			case "mtime":
				f.mtimefs = &recoveryMtimeFault{Filesystem: f.mtimefs, name: destination, err: fault}
			}
			if slices.Contains([]string{"copy-created-no-id", "copy-created-with-id", "copy-source-missing", "copy-foreign-object"}, mode) {
				// Materialize the durable state at a precise interruption
				// boundary. No deferred Go cleanup runs in this simulation.
				now := time.Now()
				archiveFS, archiveName, err := versioner.ReplacementArchiveLocation(f.versioner, source, now)
				must(t, err)
				sourceID, err := fs.InstallObjectIdentity(f.mtimefs, source, info)
				must(t, err)
				intent := installIntent{
					Target: target, Temp: temp,
					Rename: &installCaseRename{SourceBasis: basis, SourceDeleted: deleted,
						Archive: &installRenameArchive{SourceID: sourceID, Path: archiveName, URI: archiveFS.URI(), Type: archiveFS.Type(), At: now, CopyPending: true}},
				}
				_, err = f.persistInstallIntent(intent)
				must(t, err)
				writeFile(t, f.mtimefs, temp, []byte("partial"))
				if mode != "copy-created-no-id" {
					tmpInfo, err := f.mtimefs.Lstat(temp)
					must(t, err)
					intent.PreparedID, err = fs.InstallObjectIdentity(f.mtimefs, temp, tmpInfo)
					must(t, err)
					_, err = f.persistInstallIntent(intent)
					must(t, err)
				}
				if mode == "copy-source-missing" {
					must(t, f.mtimefs.Rename(source, "retained-source"))
				}
				if mode == "copy-foreign-object" {
					must(t, f.mtimefs.Rename(temp, "retained-copy"))
					writeFile(t, f.mtimefs, temp, []byte("foreign"))
				}
				before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				must(t, database.Close())
				database, err = sqlite.Open(dbPath)
				must(t, err)
				attach()
				err = f.reconcileBeforeMutation(t.Context())
				retryable := mode == "copy-created-with-id"
				if (err == nil) != retryable {
					t.Fatalf("copy boundary: recovery=%v retryable=%t", err, retryable)
				}
				pending, err := f.hasInstallIntents()
				must(t, err)
				if pending == retryable {
					t.Fatal("wrong intent retention at copy boundary")
				}
				after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				if after != before {
					t.Fatal("incomplete copy changed index")
				}
				local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
				must(t, err)
				if !ok || !sameInstallGeneration(local, basis) {
					t.Fatal("source generation lost")
				}
				if mode == "copy-source-missing" {
					must(t, equalContents(f.mtimefs, "retained-source", payload))
				} else {
					must(t, equalContents(f.mtimefs, source, payload))
				}
				if retryable {
					if _, err := f.mtimefs.Lstat(temp); !fs.IsNotExist(err) {
						t.Fatalf("known incomplete copy not removed: %v", err)
					}
					must(t, f.renameFile(t.Context(), basis, deleted, target, jobs, scans))
					close(jobs)
					_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
					must(t, err)
					must(t, equalContents(f.mtimefs, destination, payload))
				} else if mode == "copy-foreign-object" {
					must(t, equalContents(f.mtimefs, temp, []byte("foreign")))
					must(t, equalContents(f.mtimefs, "retained-copy", []byte("partial")))
				} else {
					must(t, equalContents(f.mtimefs, temp, []byte("partial")))
				}
				return
			}
			err = f.renameFile(t.Context(), basis, deleted, target, jobs, scans)
			if journalFault.failAt != 0 {
				if !errors.Is(err, fault) || journalFault.calls != journalFault.failAt || len(jobs) != 0 {
					t.Fatalf("wrong journal fault boundary: err=%v calls=%d jobs=%d", err, journalFault.calls, len(jobs))
				}
				attach()
				must(t, equalContents(f.mtimefs, source, payload))
				versions, err := f.versioner.GetVersions()
				must(t, err)
				if len(versions[source]) != 0 {
					t.Fatal("source archived without a journal")
				}
				must(t, database.Close())
				database, err = sqlite.Open(dbPath)
				must(t, err)
				attach()
				must(t, f.reconcileBeforeMutation(t.Context()))
				if _, err := f.mtimefs.Lstat(temp); !fs.IsNotExist(err) {
					t.Fatalf("failed first journal write stranded temporary copy: %v", err)
				}
				must(t, equalContents(f.mtimefs, source, payload))
				must(t, f.renameFile(t.Context(), basis, deleted, target, jobs, scans))
				close(jobs)
				_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
				must(t, err)
				must(t, equalContents(f.mtimefs, destination, payload))
				pending, err := f.hasInstallIntents()
				must(t, err)
				if pending {
					t.Fatal("successful retry retained journal")
				}
				return
			}
			switch mode {
			case "before-move", "temporary", "mtime":
				if !errors.Is(err, fault) || len(jobs) != 0 {
					t.Fatalf("wrong mutation boundary: %v jobs=%d", err, len(jobs))
				}
			default:
				must(t, err)
				if len(jobs) != 2 {
					t.Fatal("missing rename jobs")
				}
			}
			attach()
			var partialID uint64
			var partialSub events.Subscription
			if mode == "partial-updater" {
				partialSub = m.evLogger.Subscribe(events.ItemIndexResult)
				defer partialSub.Unsubscribe()
				first, second := <-jobs, <-jobs
				if first.file.Name != destination || second.file.Name != source {
					t.Fatal("unexpected production rename job order")
				}
				// The first real SQLite batch ends with the target. The
				// second batch fails before updating the source tombstone.
				batched := make(chan dbUpdateJob, 1001)
				for i := 0; i < 999; i++ {
					batched <- dbUpdateJob{file: protocol.FileInfo{Name: fmt.Sprintf("filler-%04d", i), Type: protocol.FileInfoTypeDirectory, Version: protocol.Vector{}.Update(myID.Short())}, jobType: dbUpdateHandleDir}
				}
				batched <- first
				batched <- second
				close(batched)
				f.DisableFsync = true
				faultDB := &caseRenameSecondUpdateFaultDB{DB: database, fault: fault}
				f.db = faultDB
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				count, err := f.dbUpdaterRoutine(batched, scans, cancel)
				if !errors.Is(err, fault) || ctx.Err() != context.Canceled || faultDB.calls != 2 || count != 1000 {
					t.Fatalf("wrong partial updater boundary: count=%d calls=%d err=%v", count, faultDB.calls, err)
				}
				ev, err := partialSub.Poll(time.Second)
				must(t, err)
				data := ev.Data.(map[string]any)
				partialID = data["attemptID"].(uint64)
				if partialID == 0 || data["indexStatus"] != "partial_commit" || data["targetStatus"] != "committed" || data["sourceStatus"] != "commit_unconfirmed" {
					t.Fatalf("wrong partial receipt: %v", data)
				}
				local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
				must(t, err)
				if !ok || !sameInstallGeneration(local, basis) {
					t.Fatal("source was not retained after failed second batch")
				}
				local, ok, err = database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
				must(t, err)
				if !ok || !sameInstallGeneration(local, target) {
					t.Fatal("first batch did not commit target")
				}
			}
			if mode == "before-update" || mode == "after-update" {
				close(jobs)
				f.db = &installCommitFaultDB{DB: database, mode: mode, fault: fault}
				_, cancel := context.WithCancel(t.Context())
				defer cancel()
				_, err = f.dbUpdaterRoutine(jobs, scans, cancel)
				if !errors.Is(err, fault) {
					t.Fatalf("wrong DB fault: %v", err)
				}
			}
			if mode == "partial-index" {
				must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{target}))
			}
			if mode == "wrong-bytes" {
				writeFile(t, f.mtimefs, destination, []byte("bad!"))
			}
			if versioned {
				versions, err := f.versioner.GetVersions()
				must(t, err)
				if len(versions[source]) != 1 {
					t.Fatalf("expected exact archive, got %v", versions)
				}
				if mode == "missing-archive" {
					archiveFS, archiveName, err := versioner.ReplacementArchiveLocation(f.versioner, source, versions[source][0].VersionTime)
					must(t, err)
					must(t, archiveFS.Remove(archiveName))
				}
			}
			pending, err := f.hasInstallIntents()
			must(t, err)
			if !pending {
				t.Fatal("lost case rename intent")
			}
			before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			must(t, database.Close())
			database, err = sqlite.Open(dbPath)
			must(t, err)
			attach()
			f.pendingIndexNotification = nil
			f.lastNotifiedSequence = 0
			err = f.reconcileBeforeMutation(t.Context())
			if mode == "partial-updater" {
				must(t, err)
				ev, err := partialSub.Poll(time.Second)
				must(t, err)
				data := ev.Data.(map[string]any)
				if data["attemptID"] != partialID || data["attemptEpoch"] != fileIndexAttemptEpoch || data["indexStatus"] != "recovered_committed" || data["accountingReplayed"] != false {
					t.Fatalf("uncorrelated partial recovery: %v", data)
				}
			}
			bad := mode == "wrong-bytes" || mode == "missing-archive"
			if (err != nil) != bad {
				t.Fatalf("recovery error=%v, ambiguous=%t", err, bad)
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending != bad {
				t.Fatal("wrong intent retention")
			}
			if bad {
				want := payload
				if mode == "wrong-bytes" {
					want = []byte("bad!")
				}
				must(t, equalContents(f.mtimefs, destination, want))
				return
			}
			if mode == "before-move" {
				must(t, equalContents(f.mtimefs, source, payload))
				must(t, f.renameFile(t.Context(), basis, deleted, target, jobs, scans))
				close(jobs)
				_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
				must(t, err)
				before, err = database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
			}
			must(t, equalContents(f.mtimefs, destination, payload))
			names, err := f.mtimefs.DirNames(".")
			must(t, err)
			if !slices.Contains(names, destination) || slices.Contains(names, source) {
				t.Fatalf("unexpected actual directory spellings: %v", names)
			}
			if _, err := f.mtimefs.Lstat(source); !fs.IsNotExist(err) && !fs.IsErrCaseConflict(err) {
				t.Fatalf("original spelling remains: %v", err)
			}
			local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
			must(t, err)
			if !ok || !sameInstallGeneration(local, target) {
				t.Fatal("target not committed")
			}
			local, ok, err = database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
			must(t, err)
			if !ok || !sameInstallGeneration(local, deleted) {
				t.Fatal("source tombstone not committed")
			}
			info, err = f.mtimefs.Lstat(destination)
			must(t, err)
			if !protocol.ModTimeEqual(info.ModTime(), target.ModTime(), time.Second) {
				t.Fatal("target timestamp not repaired")
			}
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			want := before
			switch mode {
			case "temporary", "mtime", "before-update":
				want += 2
			case "partial-index", "partial-updater":
				want++
			}
			if after != want {
				t.Fatalf("sequence=%d want=%d", after, want)
			}
			must(t, f.reconcileBeforeMutation(t.Context()))
			again, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if again != after {
				t.Fatal("recovery repeated index update")
			}
		})
	}
}

func TestAudit048RenameGuardSurvivesReopen(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	cfg := f.FolderConfiguration
	cfg.FilesystemType = config.FilesystemTypeBasic
	cfg.Path = t.TempDir()
	cfg.IgnorePerms = true
	f.FolderConfiguration = cfg
	f.ignores = ignore.New(cfg.Filesystem())
	dbPath := t.TempDir()
	database, err := sqlite.Open(dbPath)
	must(t, err)
	defer func() { must(t, database.Close()) }()
	attach := func() {
		f.db = database
		m.sdb = database
		f.mtimefs = cfg.Filesystem(fs.NewMtimeOption(database, cfg.ID))
	}
	attach()
	const source = "old-image"
	payload := []byte("old!")
	writeFile(t, f.mtimefs, source, payload)
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	basis, err := scanner.CreateFileInfo(info, source, f.mtimefs, false, false, f.XattrFilter)
	must(t, err)
	hash := sha256.Sum256(payload)
	basis.RawBlockSize = protocol.MinBlockSize
	basis.Blocks = []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}}
	basis.BlocksHash = protocol.BlocksHash(basis.Blocks)
	basis.Version = protocol.Vector{}.Update(myID.Short())
	must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
	basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok {
		t.Fatal("missing indexed source")
	}
	target := basis
	target.Name = "new-image"
	must(t, f.protectRenameSource(basis, target))
	modified := []byte("bad!")
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	must(t, database.Close())
	database, err = sqlite.Open(dbPath)
	must(t, err)
	attach()
	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	if err := f.checkRenameSourceDeletion(t.Context(), deleted, basis, true); err == nil {
		t.Fatal("reopened database lost source protection")
	}
	must(t, equalContents(f.mtimefs, source, modified))
	guard, err := f.readRenameGuard(source)
	must(t, err)
	if guard == nil || guard.Target != target.Name {
		t.Fatal("persistent guard missing")
	}
	// Returning the original bytes permits deletion without disabling the guard.
	writeFile(t, f.mtimefs, source, payload)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))
	must(t, f.checkRenameSourceDeletion(t.Context(), deleted, basis, true))
}
