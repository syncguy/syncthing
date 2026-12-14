// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type recoveryMtimeFault struct {
	fs.Filesystem
	name string
	err  error
}

func (f *recoveryMtimeFault) Chtimes(name string, atime, mtime time.Time) error {
	if name == f.name {
		return f.err
	}
	return f.Filesystem.Chtimes(name, atime, mtime)
}

func TestInstallRecoveryMtimeBoundary(t *testing.T) {
	for _, mode := range []string{"regular", "directory", "wrong-object", "wrong-bytes", "mapping-not-saved"} {
		t.Run(mode, func(t *testing.T) {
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
			const name = "image"
			oldData, newData := []byte("old!"), []byte("new!")
			if mode == "directory" {
				must(t, f.mtimefs.Mkdir(name, 0o755))
			} else {
				writeFile(t, f.mtimefs, name, oldData)
			}
			info, err := f.mtimefs.Lstat(name)
			must(t, err)
			basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			basis.Version = protocol.Vector{}.Update(myID.Short())
			if !basis.IsDirectory() {
				hash := sha256.Sum256(oldData)
				basis.RawBlockSize = protocol.MinBlockSize
				basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: hash[:]}}
			}
			must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
			basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok {
				t.Fatal("missing basis")
			}
			temp := fs.TempName(name)
			writeFile(t, f.mtimefs, temp, newData)
			tempInfo, err := f.mtimefs.Lstat(temp)
			must(t, err)
			target, err := scanner.CreateFileInfo(tempInfo, temp, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			target.Name = name
			target.ModifiedS -= 3600
			target.Version = basis.Version.Copy().Update(device1.Short())
			hash := sha256.Sum256(newData)
			target.RawBlockSize = protocol.MinBlockSize
			target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: hash[:]}}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			if mode == "wrong-object" {
				writeFile(t, f.mtimefs, "other", newData)
			}
			injected := errors.New("injected Chtimes failure")
			fault := &recoveryMtimeFault{Filesystem: f.mtimefs, name: name, err: injected}
			if mode == "mapping-not-saved" {
				// Simulate a timestamp setter that reports success but does
				// not establish the required real or virtual timestamp.
				fault.err = nil
			}
			f.mtimefs = fault
			jobs := make(chan dbUpdateJob, 1)
			scans := make(chan string, 8)
			receipt := &fileIndexReceipt{attemptID: 1}
			err = f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo)
			if err == nil || len(jobs) != 0 || receipt.journalKey == "" {
				t.Fatalf("partial install published: err=%v jobs=%d key=%q", err, len(jobs), receipt.journalKey)
			}
			f.mtimefs = fault.Filesystem
			must(t, equalContents(f.mtimefs, name, newData))
			if mode == "wrong-object" {
				must(t, f.mtimefs.Remove(name))
				must(t, f.mtimefs.Rename("other", name))
			}
			if mode == "wrong-bytes" {
				writeFile(t, f.mtimefs, name, []byte("bad!"))
			}
			before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			must(t, database.Close())
			database, err = sqlite.Open(dbPath)
			must(t, err)
			attach()
			err = f.reconcileBeforeMutation(t.Context())
			bad := mode == "wrong-object" || mode == "wrong-bytes"
			if (err != nil) != bad {
				t.Fatalf("recovery error=%v, ambiguous=%t", err, bad)
			}
			local, ok, readErr := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, readErr)
			if !ok {
				t.Fatal("missing indexed generation")
			}
			want := target
			wantSequence := before + 1
			if bad {
				want = basis
				wantSequence = before
			}
			if !sameInstallGeneration(local, want) {
				t.Fatal("wrong index after recovery")
			}
			pending, err := f.hasInstallIntents()
			must(t, err)
			if pending != bad {
				t.Fatal("wrong intent retention")
			}
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if after != wantSequence {
				t.Fatalf("sequence=%d want=%d", after, wantSequence)
			}
			if !bad {
				must(t, equalContents(f.mtimefs, name, newData))
				info, err := f.mtimefs.Lstat(name)
				must(t, err)
				if !protocol.ModTimeEqual(info.ModTime(), target.ModTime(), f.modTimeWindow) {
					t.Fatal("timestamp not repaired")
				}
				must(t, f.reconcileBeforeMutation(t.Context()))
				again, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				if again != after {
					t.Fatal("repeated recovery added a version")
				}
			}
		})
	}
}
