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
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type installCommitFaultDB struct {
	db.DB
	mode      string
	fault     error
	updates   int
	failures  int
	committed bool
}

func (d *installCommitFaultDB) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	d.updates++
	if d.mode == "before-update" && d.failures == 0 {
		d.failures++
		return d.fault
	}
	if err := d.DB.Update(folder, device, files, opts...); err != nil {
		return err
	}
	d.committed = true
	if d.mode == "after-update" && d.failures == 0 {
		d.failures++
		return d.fault
	}
	return nil
}

func (d *installCommitFaultDB) GetDeviceSequence(folder string, device protocol.DeviceID) (int64, error) {
	if d.mode == "sequence" && d.committed && d.failures == 0 {
		d.failures++
		return 0, d.fault
	}
	return d.DB.GetDeviceSequence(folder, device)
}

func (d *installCommitFaultDB) DeleteKV(key string) error {
	if d.mode == "delete" && d.failures == 0 {
		d.failures++
		return d.fault
	}
	return d.DB.DeleteKV(key)
}

type recoveryReceiptLogger struct {
	*recordingIndexLogger
	receipts []map[string]any
}

func (l *recoveryReceiptLogger) Log(kind events.EventType, data any) {
	l.recordingIndexLogger.Log(kind, data)
	if kind == events.ItemIndexResult {
		l.receipts = append(l.receipts, data.(map[string]any))
	}
}

// Test real SQLite transactions and the production finisher/updater.
// Reopen exercises the durable state; resetting the notification watermark
// models a new runner, not physical power loss.
func TestInstallRecoveryCommitBoundaries(t *testing.T) {
	for _, origin := range []string{"updater", "recovery"} {
		for _, mode := range []string{"before-update", "after-update", "sequence", "delete"} {
			for _, reopen := range []bool{false, true} {
				name := origin + "/" + mode
				if reopen {
					name += "/reopen"
				}
				t.Run(name, func(t *testing.T) {
					m, f := setupSendReceiveFolder(t)
					t.Cleanup(m.evCancel)
					cfg := f.FolderConfiguration
					cfg.FilesystemType = config.FilesystemTypeBasic
					cfg.Path = t.TempDir()
					cfg.IgnorePerms = true
					cfg.WeakHashMinSizeMiB = 0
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
					logger := &recoveryReceiptLogger{recordingIndexLogger: &recordingIndexLogger{Logger: events.NoopLogger}}
					f.evLogger = logger
					const path = "image"
					oldData, newData := []byte("old!"), []byte("new!")
					writeFile(t, f.mtimefs, path, oldData)
					info, err := f.mtimefs.Lstat(path)
					must(t, err)
					basis, err := scanner.CreateFileInfo(info, path, f.mtimefs, false, false, f.XattrFilter)
					must(t, err)
					hash := sha256.Sum256(oldData)
					basis.RawBlockSize = protocol.MinBlockSize
					basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: hash[:]}}
					basis.Version = protocol.Vector{}.Update(myID.Short())
					must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
					basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, path)
					must(t, err)
					if !ok {
						t.Fatal("missing basis")
					}
					seq, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
					must(t, err)
					target := basis
					target.Version = basis.Version.Copy().Update(device1.Short())
					target.Sequence = 0
					newHash := sha256.Sum256(newData)
					target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: newHash[:]}}
					target.BlocksHash = protocol.BlocksHash(target.Blocks)
					temp := fs.TempName(path)
					writeFile(t, f.mtimefs, temp, newData)
					tempInfo, err := f.mtimefs.Lstat(temp)
					must(t, err)
					jobs := make(chan dbUpdateJob, 1)
					scans := make(chan string, 8)
					receipt := &fileIndexReceipt{attemptID: 1, pulled: 1, minBlocks: 1, sources: PullerSourcesV1{Network: PullerSource{Blocks: 1, Bytes: 4}}}
					must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo))
					if receipt.journalKey == "" || len(jobs) != 1 {
						t.Fatal("missing post-install barrier")
					}
					close(jobs)
					injected := errors.New("injected installation commit fault")
					fault := &installCommitFaultDB{DB: database, mode: mode, fault: injected}
					f.db = fault
					if origin == "updater" {
						ctx, cancel := context.WithCancel(t.Context())
						defer cancel()
						_, err = f.dbUpdaterRoutine(jobs, scans, cancel)
						if ctx.Err() != context.Canceled {
							t.Fatal("updater did not cancel on fault")
						}
					} else {
						err = f.reconcileBeforeMutation(t.Context())
					}
					if !errors.Is(err, injected) || fault.failures != 1 || fault.updates != 1 {
						t.Fatalf("wrong fault boundary: %v, failures=%d updates=%d", err, fault.failures, fault.updates)
					}
					pending, err := f.hasInstallIntents()
					must(t, err)
					if !pending {
						t.Fatal("unresolved installation lost intent")
					}
					local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, path)
					must(t, err)
					want := target
					if mode == "before-update" {
						want = basis
					}
					if !ok || !sameInstallGeneration(local, want) {
						t.Fatal("wrong index at fault boundary")
					}
					if mode == "delete" {
						if len(logger.notifications) != 1 {
							t.Fatal("expected original notification")
						}
					} else if len(logger.notifications) != 0 {
						t.Fatal("notification before confirmed sequence")
					}
					blockStatsMut.Lock()
					counted := blockStats["pulled"]
					blockStatsMut.Unlock()
					if reopen {
						must(t, database.Close())
						database, err = sqlite.Open(dbPath)
						must(t, err)
						attach()
						f.pendingIndexNotification = nil
						f.lastNotifiedSequence = 0
						logger.notifications = nil
						fault.DB = database
						f.db = fault
					}
					must(t, f.reconcileBeforeMutation(t.Context()))
					pending, err = f.hasInstallIntents()
					must(t, err)
					if pending {
						t.Fatal("successful recovery retained intent")
					}
					local, ok, err = database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, path)
					must(t, err)
					if !ok || !sameInstallGeneration(local, target) {
						t.Fatal("target not committed")
					}
					after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
					must(t, err)
					if after != seq+1 || len(logger.notifications) != 1 {
						t.Fatalf("sequence=%d want=%d notifications=%d", after, seq+1, len(logger.notifications))
					}
					wantUpdates := 1
					if mode == "before-update" {
						wantUpdates++
					}
					if fault.updates != wantUpdates {
						t.Fatalf("unexpected repeated Update: %d", fault.updates)
					}
					if len(logger.receipts) == 0 {
						t.Fatal("missing recovery receipt")
					}
					last := logger.receipts[len(logger.receipts)-1]
					if last["attemptID"] != uint64(1) || last["attemptEpoch"] != fileIndexAttemptEpoch || last["indexStatus"] != "recovered_committed" || last["accountingReplayed"] != false {
						t.Fatalf("wrong recovery receipt: %v", last)
					}
					nreceipts := len(logger.receipts)
					must(t, equalContents(f.mtimefs, path, newData))
					must(t, f.reconcileBeforeMutation(t.Context()))
					again, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
					must(t, err)
					blockStatsMut.Lock()
					afterCount := blockStats["pulled"]
					blockStatsMut.Unlock()
					if afterCount != counted || len(logger.receipts) != nreceipts {
						t.Fatal("recovery replayed accounting or receipt")
					}
					if again != after || len(logger.notifications) != 1 {
						t.Fatal("repeated recovery changed sequence or notified twice")
					}
				})
			}
		}
	}
}
