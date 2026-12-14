// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type deletionFaultFS struct {
	fs.Filesystem
	name, parent                  string
	removeErr, statErr, parentErr error
	removeFirst, attempted        bool
}

func (f *deletionFaultFS) Remove(name string) error {
	if name != f.name {
		return f.Filesystem.Remove(name)
	}
	f.attempted = true
	if f.removeFirst {
		if err := f.Filesystem.Remove(name); err != nil {
			return err
		}
	}
	return f.removeErr
}

func (f *deletionFaultFS) Lstat(name string) (fs.FileInfo, error) {
	if name == f.parent && f.parentErr != nil {
		return nil, f.parentErr
	}
	if name == f.name && f.attempted && f.statErr != nil {
		return nil, f.statErr
	}
	return f.Filesystem.Lstat(name)
}

func TestPullDeletionIOFailure(t *testing.T) {
	for _, directory := range []bool{false, true} {
		kind := "file"
		if directory {
			kind = "directory"
		}
		for _, mode := range []string{"stat-io", "stat-permission", "remove-notexist-but-present", "confirmed-absence", "parent-io", "parent-permission", "parent-file", "parent-link"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				m, f := setupSendReceiveFolder(t)
				t.Cleanup(m.evCancel)
				const parent = "parent"
				name := filepath.Join(parent, "item")
				must(t, f.mtimefs.Mkdir(parent, 0o755))
				if directory {
					must(t, f.mtimefs.Mkdir(name, 0o755))
				} else {
					writeFile(t, f.mtimefs, name, []byte("old data"))
				}
				info, err := f.mtimefs.Lstat(name)
				must(t, err)
				basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
				must(t, err)
				basis.Version = protocol.Vector{}.Update(myID.Short())
				must(t, f.db.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
				basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok {
					t.Fatal("missing indexed basis")
				}
				target := basis
				target.SetDeleted(device1.Short())
				target.Version = basis.Version.Copy().Update(device1.Short())
				injected := errors.New("injected filesystem I/O error")
				fault := &deletionFaultFS{Filesystem: f.mtimefs, name: name, parent: parent, removeErr: injected}
				wantDeleted := false
				switch mode {
				case "stat-io":
					fault.statErr = injected
				case "stat-permission":
					fault.statErr = os.ErrPermission
				case "remove-notexist-but-present":
					fault.removeErr = fs.ErrNotExist
				case "confirmed-absence":
					fault.removeFirst = true
					wantDeleted = true
				case "parent-io":
					fault.parentErr = injected
				case "parent-permission":
					fault.parentErr = os.ErrPermission
				case "parent-file", "parent-link":
					must(t, f.mtimefs.Rename(parent, "outside"))
					if mode == "parent-file" {
						writeFile(t, f.mtimefs, parent, []byte("unrelated"))
					} else {
						must(t, f.mtimefs.CreateSymlink("outside", parent))
					}
					wantDeleted = true
				}
				sub := m.evLogger.Subscribe(events.ItemFinished)
				defer sub.Unsubscribe()
				checkResult := func(wantSuccess bool) {
					ev, err := sub.Poll(time.Second)
					must(t, err)
					data := ev.Data.(map[string]any)
					message, _ := data["error"].(*string)
					if data["action"] != "delete" || data["item"] != name || (message == nil) != wantSuccess {
						t.Fatalf("incorrect delete event: %v, success=%t", data, wantSuccess)
					}
				}
				f.mtimefs = fault
				jobs := make(chan dbUpdateJob, 1)
				scans := make(chan string, 8)
				runDelete := func() {
					if directory {
						f.processDeletions(t.Context(), nil, []protocol.FileInfo{target}, jobs, scans)
					} else {
						f.processDeletions(t.Context(), map[string]protocol.FileInfo{name: target}, nil, jobs, scans)
					}
				}
				runDelete()
				checkResult(wantDeleted)
				if (len(jobs) == 1) != wantDeleted {
					t.Fatalf("incorrect deletion confirmation, jobs=%d wantDeleted=%t", len(jobs), wantDeleted)
				}
				f.mtimefs = fault.Filesystem
				if !wantDeleted {
					local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
					must(t, err)
					if !ok || !sameInstallGeneration(local, basis) {
						t.Fatal("failed deletion changed index")
					}
					if _, err := f.mtimefs.Lstat(name); err != nil {
						t.Fatal("failed deletion lost file:", err)
					}
					runDelete()
					checkResult(true)
					if len(jobs) != 1 {
						t.Fatal("deletion did not converge after fault removed")
					}
				}
				close(jobs)
				count, err := f.dbUpdaterRoutine(jobs, scans, func() {})
				must(t, err)
				if count != 1 {
					t.Fatalf("committed %d deletions", count)
				}
				local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || !local.IsDeleted() {
					t.Fatal("missing confirmed tombstone")
				}
				if mode == "parent-file" || mode == "parent-link" {
					if _, err := f.mtimefs.Lstat(filepath.Join("outside", "item")); err != nil {
						t.Fatal("deleted unrelated child:", err)
					}
				}
			})
		}
	}
}
