// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type typeTransitionFaultFS struct {
	fs.Filesystem
	remove, from, to string
	fault            error
}

func (f *typeTransitionFaultFS) Remove(name string) error {
	if name == f.remove {
		return f.fault
	}
	return f.Filesystem.Remove(name)
}

func (f *typeTransitionFaultFS) Rename(from, to string) error {
	if from == f.from && to == f.to {
		return f.fault
	}
	return f.Filesystem.Rename(from, to)
}

// Actual filesystem and reopened SQLite, with faults confined to the
// selected destructive operation. The production preflight and finisher
// are used even when Finder is disabled.
func TestInstallTypeTransitionRecovery(t *testing.T) {
	for _, mode := range []string{"known-child", "ignored-child", "remove-denied", "rename-denied", "third-object", "bad-temp", "symlink"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "symlink" && build.IsWindows {
				t.Skip("BasicFilesystem does not support symlinks on Windows")
			}
			// Stop the standard FakeFS-backed test model before attaching
			// the native filesystem. No initial background scan ever opens
			// the native test directory; only the calls below may use it.
			m, f := setupSendReceiveFolder(t)
			t.Cleanup(m.evCancel)
			cfg := f.FolderConfiguration
			cfg.FilesystemType = config.FilesystemTypeBasic
			cfg.Path = t.TempDir()
			cfg.IgnorePerms = true
			cfg.WeakHashMinSizeMiB = 0
			cfg.RescanIntervalS = 0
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
			reopen := func() {
				must(t, database.Close())
				database, err = sqlite.Open(dbPath)
				must(t, err)
				attach()
			}

			const name = "P"
			temp := fs.TempName(name)
			oldData, newData := []byte("old child or link target"), []byte("replacement payload")
			hash := sha256.Sum256(newData)
			if mode == "symlink" {
				writeFile(t, f.mtimefs, "link-target", oldData)
				must(t, f.mtimefs.CreateSymlink("link-target", name))
			} else {
				must(t, f.mtimefs.Mkdir(name, 0o755))
			}
			if mode == "third-object" {
				must(t, f.mtimefs.Mkdir("intruder", 0o755))
				writeFile(t, f.mtimefs, "intruder/important", oldData)
			}
			child := ""
			switch mode {
			case "known-child":
				child = "P/x"
				writeFile(t, f.mtimefs, child, oldData)
				info, err := f.mtimefs.Lstat(child)
				must(t, err)
				fi, err := scanner.CreateFileInfo(info, child, f.mtimefs, false, false, f.XattrFilter)
				must(t, err)
				h := sha256.Sum256(oldData)
				fi.RawBlockSize = protocol.MinBlockSize
				fi.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: h[:]}}
				fi.Version = protocol.Vector{}.Update(myID.Short())
				must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{fi}))
			case "ignored-child":
				child = "P/secret"
				must(t, f.ignores.Parse(strings.NewReader("P/secret\n"), ".stignore"))
				writeFile(t, f.mtimefs, child, oldData)
			}
			if child != "" {
				// A disposable item must not be removed by a failed dry run.
				writeFile(t, f.mtimefs, fs.TempName(child), oldData)
			}
			info, err := f.mtimefs.Lstat(name)
			must(t, err)
			basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			basis.Version = protocol.Vector{}.Update(myID.Short())
			must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
			basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok {
				t.Fatal("missing basis")
			}

			writeFile(t, f.mtimefs, temp, newData)
			tempInfo, err := f.mtimefs.Lstat(temp)
			must(t, err)
			target, err := scanner.CreateFileInfo(tempInfo, temp, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			target.Name = name
			target.Version = basis.Version.Copy().Update(device1.Short())
			target.RawBlockSize = protocol.MinBlockSize
			target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: hash[:]}}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)

			injected := errors.New("injected type transition fault")
			fault := &typeTransitionFaultFS{Filesystem: f.mtimefs, fault: injected}
			switch mode {
			case "remove-denied":
				fault.remove = name
			case "rename-denied", "third-object", "bad-temp", "symlink":
				fault.from, fault.to = temp, name
			}
			f.mtimefs = fault
			jobs := make(chan dbUpdateJob, 1)
			scans := make(chan string, 8)
			receipt := &fileIndexReceipt{attemptID: 1}
			err = f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo)
			if err == nil || len(jobs) != 0 {
				t.Fatalf("expected failed or deferred attempt, err=%v jobs=%d", err, len(jobs))
			}
			if mode == "known-child" && !errors.Is(err, errDirNotEmpty) {
				t.Fatalf("expected known-child deferral, got %v", err)
			}
			if mode == "ignored-child" && !errors.Is(err, errDirHasIgnored) {
				t.Fatalf("expected ignored-child deferral, got %v", err)
			}
			f.mtimefs = fault.Filesystem
			pending, err := f.hasInstallIntents()
			must(t, err)
			if child != "" {
				if pending || receipt.journalKey != "" {
					t.Fatal("read-only deferral left an intent")
				}
				must(t, equalContents(f.mtimefs, child, oldData))
				must(t, equalContents(f.mtimefs, fs.TempName(child), oldData))
				must(t, equalContents(f.mtimefs, temp, newData))
				reopen()
				must(t, f.recoverInstallIntents(t.Context()))
				if mode == "ignored-child" {
					return
				}
				// Model the separately committed child deletion; after a
				// second reopen the directory is eligible for installation.
				must(t, f.mtimefs.Remove(child))
				deleted, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, child)
				must(t, err)
				if !ok {
					t.Fatal("missing known child")
				}
				deleted.SetDeleted(device1.Short())
				must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{deleted}))
				reopen()
			} else if !pending || receipt.journalKey == "" {
				t.Fatal("destructive attempt lost its intent")
			}
			if mode == "third-object" {
				must(t, f.mtimefs.Rename("intruder", name))
			}
			if mode == "bad-temp" {
				writeFile(t, f.mtimefs, temp, []byte("unverified bytes!!!"))
			}
			before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			reopen()
			err = f.recoverInstallIntents(t.Context())
			if mode == "third-object" || mode == "bad-temp" {
				if err == nil {
					t.Fatal("ambiguous replacement was accepted")
				}
				pending, err = f.hasInstallIntents()
				must(t, err)
				if !pending {
					t.Fatal("ambiguous replacement lost intent")
				}
				if mode == "third-object" {
					must(t, equalContents(f.mtimefs, "P/important", oldData))
				} else if _, err := f.mtimefs.Lstat(name); !fs.IsNotExist(err) {
					t.Fatal("unverified temp was installed")
				}
				local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || !sameInstallGeneration(local, basis) {
					t.Fatal("ambiguous recovery changed index")
				}
				return
			}
			must(t, err)
			if mode == "remove-denied" || mode == "known-child" {
				// The original object is intact, so retry without the fault.
				local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || !sameInstallGeneration(local, basis) {
					t.Fatal("aborted replacement changed indexed basis")
				}
				pending, err = f.hasInstallIntents()
				must(t, err)
				if pending {
					t.Fatal("verified original basis retained intent")
				}
				tempInfo, err = f.mtimefs.Lstat(temp)
				must(t, err)
				receipt = &fileIndexReceipt{attemptID: 2}
				must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo))
				close(jobs)
				count, err := f.dbUpdaterRoutine(jobs, scans, func() {})
				must(t, err)
				if count != 1 {
					t.Fatalf("retry committed %d items", count)
				}
			}
			must(t, equalContents(f.mtimefs, name, newData))
			local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok || !sameInstallGeneration(local, target) {
				t.Fatal("wrong installed generation")
			}
			if mode == "symlink" {
				must(t, equalContents(f.mtimefs, "link-target", oldData))
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("confirmed installation retained intent")
			}
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if after != before+1 {
				t.Fatalf("sequence before=%d after=%d", before, after)
			}
			reopen()
			must(t, f.recoverInstallIntents(t.Context()))
			last, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if last != after {
				t.Fatal("reopen created a second committed version")
			}
		})
	}
}
