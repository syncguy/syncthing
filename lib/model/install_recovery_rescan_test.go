// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type forcedRescanReadHook struct {
	db.DB
	name string
	hook func()
}

func (d *forcedRescanReadHook) GetDeviceFile(folder string, device protocol.DeviceID, name string) (protocol.FileInfo, bool, error) {
	if name == d.name && device == protocol.LocalDeviceID && d.hook != nil {
		hook := d.hook
		d.hook = nil
		hook()
	}
	return d.DB.GetDeviceFile(folder, device, name)
}

func TestInstallRecoveryRescanNewTicket(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	const name = "image"
	data := []byte("indexed content")
	writeFile(t, f.mtimefs, name, data)
	info, err := f.mtimefs.Lstat(name)
	must(t, err)
	current, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
	must(t, err)
	hash := sha256.Sum256(data)
	current.RawBlockSize = protocol.MinBlockSize
	current.Blocks = []protocol.BlockInfo{{Size: len(data), Hash: hash[:]}}
	current.Version = protocol.Vector{}.Update(myID.Short())
	must(t, f.db.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{current}))
	current, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || current.Sequence <= 0 {
		t.Fatal("missing indexed generation")
	}
	old := current
	old.Sequence--
	f.ScheduleForceRescan(old)
	fault := &forcedRescanReadHook{DB: f.db, name: name}
	f.db = fault
	defer func() { f.db = fault.DB }()
	fault.hook = func() {
		// Called after the handler snapshots its queue. A producer must
		// be able to enqueue while the database read is in progress.
		f.ScheduleForceRescan(current)
		// A delayed older request must not replace the new ticket.
		f.ScheduleForceRescan(old)
	}
	must(t, f.handleForcedRescans(t.Context()))
	f.forcedRescanPathsMut.Lock()
	ticket := f.forcedRescanPaths[name]
	f.forcedRescanPathsMut.Unlock()
	if ticket == nil || ticket.sequence != current.Sequence {
		t.Fatal("new ticket lost when the stale snapshot was retired")
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || !sameInstallGeneration(local, current) || local.Sequence != current.Sequence {
		t.Fatal("stale ticket invalidated current generation")
	}
	must(t, f.handleForcedRescans(t.Context()))
	f.forcedRescanPathsMut.Lock()
	remaining := len(f.forcedRescanPaths)
	f.forcedRescanPathsMut.Unlock()
	if remaining != 0 {
		t.Fatal("processed ticket remained queued")
	}
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || local.IsInvalid() || len(local.Blocks) != 1 || !bytes.Equal(local.Blocks[0].Hash, hash[:]) {
		t.Fatal("current ticket did not restore verified index")
	}
}

type forcedRescanRetryDB struct {
	db.DB
	name        string
	fault       error
	invalidated bool
	failed      chan struct{}
}

func (d *forcedRescanRetryDB) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	for _, file := range files {
		if device != protocol.LocalDeviceID || file.Name != d.name {
			continue
		}
		if file.MustRescan() {
			if err := d.DB.Update(folder, device, files, opts...); err != nil {
				return err
			}
			d.invalidated = true
			return nil
		}
		if d.invalidated && d.failed != nil {
			close(d.failed)
			d.failed = nil
			return d.fault
		}
	}
	return d.DB.Update(folder, device, files, opts...)
}

// Once MustRescan is committed, a failed scanner Update must leave the
// ticket queued. The actual folder-loop retry timer must finish the work
// without a second ScheduleForceRescan, manual scan or recovery call.
func TestInstallRecoveryRescanRetryTimer(t *testing.T) {
	w, cfg := newDefaultCfgWrapper(t)
	cfg.PullerPauseS = 1
	cfg.RescanIntervalS = 0
	cfg.FSWatcherEnabled = false
	setFolder(t, w, cfg)
	m := setupModel(t, w)
	defer cleanupModel(m)
	runner, ok := m.folderRunners.Get(cfg.ID)
	if !ok {
		t.Fatal("missing runner")
	}
	f := runner.(*sendReceiveFolder)
	const name = "image"
	oldData, newData := []byte("old!"), []byte("new!")
	writeFile(t, f.mtimefs, name, oldData)
	must(t, m.ScanFolder(cfg.ID))
	basis, ok, err := m.CurrentFolderFile(cfg.ID, name)
	must(t, err)
	if !ok {
		t.Fatal("missing basis")
	}
	failed := make(chan struct{})
	fault := &forcedRescanRetryDB{name: name, fault: errors.New("injected rescan Update failure"), failed: failed}
	must(t, f.doInSync(func(context.Context) error {
		writeFile(t, f.mtimefs, name, newData)
		fault.DB = f.db
		f.db = fault
		f.ScheduleForceRescan(basis)
		return nil
	}))
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("rescan did not reach the injected failure")
	}
	// No further event is sent to the folder loop. Wait for the timer's
	// successful retry, checking the persisted index and queue separately.
	want := sha256.Sum256(newData)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		local, ok, err := m.CurrentFolderFile(cfg.ID, name)
		must(t, err)
		f.forcedRescanPathsMut.Lock()
		remaining := len(f.forcedRescanPaths)
		f.forcedRescanPathsMut.Unlock()
		if ok && !local.IsInvalid() && len(local.Blocks) == 1 && bytes.Equal(local.Blocks[0].Hash, want[:]) && remaining == 0 {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("timer did not finish rescan: index=%v queue=%d", local, remaining)
		case <-tick.C:
		}
	}
}
