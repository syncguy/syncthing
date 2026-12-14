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
	"strings"
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type rc2InstallUpdateFault struct {
	db.DB
	target protocol.FileInfo
	err error
	failures int
	limit int
}

func (d *rc2InstallUpdateFault) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	if d.failures < d.limit && device == protocol.LocalDeviceID {
		for _, file := range files {
			if sameInstallGeneration(file, d.target) {
				d.failures++
				return d.err
			}
		}
	}
	return d.DB.Update(folder, device, files, opts...)
}

// Run the production install and database updater on a real filesystem and
// SQLite database, stopping the folder service to control the next event.
// A buffered job channel is the post-rename, pre-Update barrier.
func TestForcedRescanWhileInstallPending(t *testing.T) {
	for _, order := range []string{"forced-first", "recovery-first", "forced-retry"} {
		forcedFirst := order != "recovery-first"
		t.Run(order, func(t *testing.T) {
			w, cfg := newDefaultCfgWrapper(t)
			cfg.FilesystemType = config.FilesystemTypeBasic
			cfg.Path = t.TempDir()
			cfg.IgnorePerms = true
			cfg.WeakHashMinSizeMiB = 0
			cfg.RescanIntervalS = 0
			setFolder(t, w, cfg)
			m := setupModel(t, w)
			m.cancel()
			<-m.stopped
			t.Cleanup(m.evCancel)
			runner, ok := m.folderRunners.Get(cfg.ID)
			if !ok {
				t.Fatal("fixture: folder runner missing")
			}
			f := runner.(*sendReceiveFolder)
			f.tempPullErrors = make(map[string]string)
			const name = "image"
			oldData, newData := []byte("old payload"), []byte("new payload")
			oldHash, newHash := sha256.Sum256(oldData), sha256.Sum256(newData)
			writeFile(t, f.mtimefs, name, oldData)
			info, err := f.mtimefs.Lstat(name)
			must(t, err)
			basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
			must(t, err)
			basis.RawBlockSize = protocol.MinBlockSize
			basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: oldHash[:]}}
			basis.Version = protocol.Vector{}.Update(myID.Short())
			must(t, f.db.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
			basis, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok {
				t.Fatal("fixture: basis not indexed")
			}
			beforeSeq, err := f.db.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			target := basis
			target.Version = basis.Version.Copy().Update(device1.Short())
			target.Sequence = 0
			target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: newHash[:]}}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			temp := fs.TempName(name)
			writeFile(t, f.mtimefs, temp, newData)
			tempInfo, err := f.mtimefs.Lstat(temp)
			must(t, err)

			injected := errors.New("rc2 injected Update failure before commit")
			database := &rc2InstallUpdateFault{DB: f.db, target: target, err: injected, limit: 1}
			f.db = database
			defer func() { f.db = database.DB }()
			logger := &recordingIndexLogger{Logger: events.NoopLogger}
			f.evLogger = logger
			jobs := make(chan dbUpdateJob, 1)
			scans := make(chan string, 8)
			receipt := &fileIndexReceipt{attemptID: 1}
			must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo))
			if len(jobs) != 1 || receipt.journalKey == "" {
				t.Fatal("fixture: post-rename barrier not reached")
			}
			must(t, equalContents(f.mtimefs, name, newData))
			local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok || !sameInstallGeneration(local, basis) {
				t.Fatal("fixture: old index not retained at post-rename barrier")
			}
			// Actual incoming request with old SHA must fail validation and
			// schedule the production forced-rescan handler.
			response, err := m.Request(newFakeConnection(device1, m), &protocol.Request{
				Folder: f.folderID, Name: name, Size: len(oldData), Hash: oldHash[:],
			})
			if response != nil {
				response.Close()
			}
			if !errors.Is(err, protocol.ErrNoSuchFile) {
				t.Fatalf("fixture: old block request returned %v", err)
			}
			f.forcedRescanPathsMut.Lock()
			_, scheduled := f.forcedRescanPaths[name]
			f.forcedRescanPathsMut.Unlock()
			if !scheduled {
				t.Fatal("fixture: old block request did not schedule forced rescan")
			}

			close(jobs)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			count, err := f.dbUpdaterRoutine(jobs, scans, cancel)
			if !errors.Is(err, injected) || count != 0 || database.failures != 1 || ctx.Err() != context.Canceled {
				t.Fatalf("fixture: expected one failed precommit Update, count=%d err=%v failures=%d", count, err, database.failures)
			}
			pending, err := f.hasInstallIntents()
			must(t, err)
			if !pending || len(logger.notifications) != 0 {
				t.Fatal("fixture: failed commit lost intent or published confirmation")
			}
			local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok || !sameInstallGeneration(local, basis) {
				t.Fatal("fixture: injected failure changed local index")
			}
			t.Log("D3.2 post-rename old request and failed Update confirmed")

			if order == "forced-retry" {
				database.limit = 2
				if err := f.handleForcedRescans(t.Context()); !errors.Is(err, injected) {
					t.Fatalf("expected failed recovery before invalidation, got %v", err)
				}
				f.forcedRescanPathsMut.Lock()
				ticket := f.forcedRescanPaths[name]
				f.forcedRescanPathsMut.Unlock()
				if ticket == nil || ticket.sequence != basis.Sequence || !ticket.version.Equal(basis.Version) {
					t.Fatal("failed recovery lost queued generation")
				}
				stillPending, err := f.hasInstallIntents()
				must(t, err)
				local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !stillPending || !ok || !sameInstallGeneration(local, basis) || len(logger.notifications) != 0 {
					t.Fatal("failed recovery invalidated the basis or confirmed installation")
				}
			}
			if forcedFirst {
				err = f.handleForcedRescans(t.Context())
				if err != nil {
					local, ok, readErr := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
					must(t, readErr)
					pending, readErr := f.hasInstallIntents()
					must(t, readErr)
					if ok && pending && local.LocalFlags&protocol.FlagLocalMustRescan != 0 &&
						local.Size == 0 && strings.Contains(err.Error(), "local index generation changed") {
						t.Fatalf("D3.2 REPRODUCED: forced rescan destroyed indexed basis before recovery: %v", err)
					}
					t.Fatalf("unexpected forced rescan error (not confirmed D3.2): %v", err)
				}
				must(t, f.recoverInstallIntents(t.Context()))
			} else {
				must(t, f.recoverInstallIntents(t.Context()))
				must(t, f.handleForcedRescans(t.Context()))
			}
			local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok || !sameInstallGeneration(local, target) {
				t.Fatal("recovery did not commit exact target generation")
			}
			must(t, equalContents(f.mtimefs, name, newData))
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("confirmed installation retained durable intent")
			}
			afterSeq, err := f.db.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if afterSeq != beforeSeq+1 || len(logger.notifications) != 1 {
				t.Fatalf("recovery must commit and notify once: before=%d after=%d notifications=%d", beforeSeq, afterSeq, len(logger.notifications))
			}
			f.forcedRescanPathsMut.Lock()
			remaining := len(f.forcedRescanPaths)
			f.forcedRescanPathsMut.Unlock()
			if remaining != 0 {
				t.Fatalf("obsolete rescan ticket survived: %d", remaining)
			}
			must(t, f.recoverInstallIntents(t.Context()))
			lastSeq, err := f.db.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if lastSeq != afterSeq || len(logger.notifications) != 1 {
				t.Fatal("repeated recovery added a version or notification")
			}
		})
	}
}
