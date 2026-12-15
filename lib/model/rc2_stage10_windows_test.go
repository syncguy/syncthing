// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows && cgo

package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/versioner"
)

const stage10Exit = 77

type stage10CrashDB struct {
	db.DB
	at string
}

func (d *stage10CrashDB) PutKV(key string, data []byte) error {
	err := d.DB.PutKV(key, data)
	if err == nil && d.at == "putkv" {
		stage10ExitAt(d.at)
	}
	return err
}

func (d *stage10CrashDB) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	err := d.DB.Update(folder, device, files, opts...)
	if err == nil && d.at == "update" {
		stage10ExitAt(d.at)
	}
	return err
}

func (d *stage10CrashDB) DeleteKV(key string) error {
	err := d.DB.DeleteKV(key)
	if err == nil && d.at == "deletekv" {
		stage10ExitAt(d.at)
	}
	return err
}

type stage10CrashFS struct {
	fs.Filesystem
	at string
}

func (f *stage10CrashFS) Rename(from, to string) error {
	if (f.at == "archive-before-install" || f.at == "conflict-before-install") && from == fs.TempName("image") && to == "image" {
		if _, err := f.Filesystem.Lstat(to); fs.IsNotExist(err) {
			stage10ExitAt(f.at)
		}
	}
	err := f.Filesystem.Rename(from, to)
	if err == nil && f.at == "rename" && from == fs.TempName("image") && to == "image" {
		stage10ExitAt(f.at)
	}
	return err
}

func (f *stage10CrashFS) Chtimes(name string, atime, mtime time.Time) error {
	err := f.Filesystem.Chtimes(name, atime, mtime)
	if err == nil && f.at == "chtimes" && name == "image" {
		stage10ExitAt(f.at)
	}
	return err
}

func stage10ExitAt(boundary string) {
	fmt.Printf("STAGE10_EXIT after %s pid=%d\n", boundary, os.Getpid())
	os.Exit(stage10Exit) // Deliberately no defers, no SQLite Close, no orderly shutdown.
}

func stage10NativeFolder(t *testing.T, root string) (*sendReceiveFolder, db.DB) {
	t.Helper()
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	cfg := f.FolderConfiguration
	cfg.FilesystemType = config.FilesystemTypeBasic
	cfg.Path = filepath.Join(root, "files")
	cfg.IgnorePerms = true
	cfg.WeakHashMinSizeMiB = 0
	must(t, os.MkdirAll(cfg.Path, 0o700))
	f.FolderConfiguration = cfg
	f.ignores = ignore.New(cfg.Filesystem())
	dbPath := filepath.Join(root, "db")
	must(t, os.MkdirAll(dbPath, 0o700))
	database, err := sqlite.Open(dbPath)
	must(t, err)
	t.Cleanup(func() { must(t, database.Close()) })
	f.db = database
	m.sdb = database
	f.mtimefs = cfg.Filesystem(fs.NewMtimeOption(database, cfg.ID))
	return f, database
}

func TestRC2Stage10WindowsProcessRecovery(t *testing.T) {
	if root := os.Getenv("ST_RC2_CHILD_ROOT"); root != "" {
		at := os.Getenv("ST_RC2_CHILD_BOUNDARY")
		f, database := stage10NativeFolder(t, root)
		oldData, newData := []byte("old!"), []byte("new!")
		const name = "image"
		writeFile(t, f.mtimefs, name, oldData)
		info, err := f.mtimefs.Lstat(name)
		must(t, err)
		basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
		must(t, err)
		h := sha256.Sum256(oldData)
		basis.RawBlockSize = protocol.MinBlockSize
		basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: h[:]}}
		basis.Version = protocol.Vector{}.Update(myID.Short())
		must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
		basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok {
			t.Fatal("basis missing")
		}
		temp := fs.TempName(name)
		writeFile(t, f.mtimefs, temp, newData)
		tempInfo, err := f.mtimefs.Lstat(temp)
		must(t, err)
		target := basis
		target.Version = basis.Version.Copy().Update(device1.Short())
		target.Sequence = 0
		target.ModifiedS -= 3600
		hNew := sha256.Sum256(newData)
		target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: hNew[:]}}
		target.BlocksHash = protocol.BlocksHash(target.Blocks)
		f.db = &stage10CrashDB{DB: database, at: at}
		f.mtimefs = &stage10CrashFS{Filesystem: f.mtimefs, at: at}
		jobs := make(chan dbUpdateJob, 1)
		scans := make(chan string, 8)
		must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, &fileIndexReceipt{attemptID: 1}, nil, tempInfo))
		close(jobs)
		_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
		must(t, err)
		t.Fatal("selected process exit boundary was not reached")
	}

	for _, at := range []string{"putkv", "rename", "chtimes", "update", "deletekv"} {
		t.Run(at, func(t *testing.T) {
			root := t.TempDir()
			exe, err := os.Executable()
			must(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRC2Stage10WindowsProcessRecovery$", "-test.v")
			cmd.Env = append(os.Environ(), "ST_RC2_CHILD_ROOT="+root, "ST_RC2_CHILD_BOUNDARY="+at)
			output, err := cmd.CombinedOutput()
			t.Logf("child output:\n%s", output)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
				t.Fatalf("child exit: %v", err)
			}
			f, database := stage10NativeFolder(t, root)
			pending, err := f.hasInstallIntents()
			must(t, err)
			if pending != (at != "deletekv") {
				t.Fatalf("unexpected intent state before recovery: %t", pending)
			}
			before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			must(t, f.reconcileBeforeMutation(t.Context()))
			local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, "image")
			must(t, err)
			want := []byte("new!")
			if at == "putkv" {
				want = []byte("old!")
				must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
			}
			must(t, equalContents(f.mtimefs, "image", want))
			hash := sha256.Sum256(want)
			if !ok || local.IsDeleted() || len(local.Blocks) != 1 || string(local.Blocks[0].Hash) != string(hash[:]) {
				t.Fatalf("wrong recovered index: %+v", local)
			}
			info, err := f.mtimefs.Lstat("image")
			must(t, err)
			if !protocol.ModTimeEqual(info.ModTime(), local.ModTime(), f.modTimeWindow) {
				t.Fatal("recovered timestamp mismatch")
			}
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			wantSequence := before
			if at == "rename" || at == "chtimes" {
				wantSequence++
			}
			if after != wantSequence {
				t.Fatalf("sequence=%d want=%d", after, wantSequence)
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("intent retained after successful recovery")
			}
			must(t, f.reconcileBeforeMutation(t.Context()))
			again, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if again != after {
				t.Fatal("repeated recovery changed index")
			}
			t.Logf("STAGE10_RECOVER after %s parent pid=%d sequence=%d", at, os.Getpid(), after)
		})
	}
}

func TestRC2Stage10WindowsLockedInstall(t *testing.T) {
	root := t.TempDir()
	f, database := stage10NativeFolder(t, root)
	const name = "image"
	oldData, newData := []byte("old!"), []byte("new!")
	writeFile(t, f.mtimefs, name, oldData)
	info, err := f.mtimefs.Lstat(name)
	must(t, err)
	basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
	must(t, err)
	oldHash := sha256.Sum256(oldData)
	basis.RawBlockSize = protocol.MinBlockSize
	basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: oldHash[:]}}
	basis.Version = protocol.Vector{}.Update(myID.Short())
	must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
	basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok {
		t.Fatal("missing indexed basis")
	}
	temp := fs.TempName(name)
	writeFile(t, f.mtimefs, temp, newData)
	tempInfo, err := f.mtimefs.Lstat(temp)
	must(t, err)
	target := basis
	target.Version = basis.Version.Copy().Update(device1.Short())
	target.Sequence = 0
	newHash := sha256.Sum256(newData)
	target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: newHash[:]}}
	target.BlocksHash = protocol.BlocksHash(target.Blocks)
	ptr, err := syscall.UTF16PtrFromString(filepath.Join(root, "files", name))
	must(t, err)
	// Real NTFS sharing violation: allow readers and writers, deny delete.
	handle, err := syscall.CreateFile(ptr, syscall.GENERIC_READ, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE,
		nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	must(t, err)
	locked := true
	defer func() {
		if locked {
			syscall.CloseHandle(handle)
		}
	}()
	jobs := make(chan dbUpdateJob, 1)
	scans := make(chan string, 8)
	receipt := &fileIndexReceipt{attemptID: 1}
	err = f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo)
	if err == nil || len(jobs) != 0 || receipt.journalKey == "" {
		t.Fatalf("native lock did not block installation: %v, jobs=%d", err, len(jobs))
	}
	t.Logf("actual NTFS rename failure: %v", err)
	must(t, equalContents(f.mtimefs, name, oldData))
	must(t, equalContents(f.mtimefs, temp, newData))
	must(t, syscall.CloseHandle(handle))
	locked = false
	must(t, f.reconcileBeforeMutation(t.Context()))
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("intent retained after verified rollback")
	}
	receipt = &fileIndexReceipt{attemptID: 2}
	must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo))
	close(jobs)
	_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
	must(t, err)
	must(t, equalContents(f.mtimefs, name, newData))
	local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("retry did not install target generation")
	}
}

func TestAudit048WindowsPreservedBasisRecovery(t *testing.T) {
	if root := os.Getenv("ST_AUDIT048_CHILD_ROOT"); root != "" {
		at := os.Getenv("ST_AUDIT048_CHILD_BOUNDARY")
		f, database := stage10NativeFolder(t, root)
		if at == "archive-before-install" {
			cfg := f.FolderConfiguration
			cfg.Versioning.Type = "simple"
			cfg.Versioning.Params = map[string]string{"keep": "5"}
			f.FolderConfiguration = cfg
			v, err := versioner.New(cfg)
			must(t, err)
			f.versioner = v
		}
		f.MaxConflicts = 5
		oldData, newData := []byte("old!"), []byte("new!")
		const name = "image"
		writeFile(t, f.mtimefs, name, oldData)
		info, err := f.mtimefs.Lstat(name)
		must(t, err)
		basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
		must(t, err)
		h := sha256.Sum256(oldData)
		basis.RawBlockSize = protocol.MinBlockSize
		basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: h[:]}}
		basis.Version = protocol.Vector{}.Update(myID.Short())
		must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
		basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok {
			t.Fatal("basis missing")
		}
		temp := fs.TempName(name)
		writeFile(t, f.mtimefs, temp, newData)
		tempInfo, err := f.mtimefs.Lstat(temp)
		must(t, err)
		target := basis
		target.Version = basis.Version.Copy().Update(device1.Short())
		if at == "conflict-before-install" {
			target.Version = protocol.Vector{}.Update(device1.Short())
		}
		target.Sequence = 0
		target.ModifiedS -= 3600
		hNew := sha256.Sum256(newData)
		target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: hNew[:]}}
		target.BlocksHash = protocol.BlocksHash(target.Blocks)
		f.db = &stage10CrashDB{DB: database, at: at}
		f.mtimefs = &stage10CrashFS{Filesystem: f.mtimefs, at: at}
		jobs := make(chan dbUpdateJob, 1)
		scans := make(chan string, 8)
		must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, &fileIndexReceipt{attemptID: 1}, nil, tempInfo))
		close(jobs)
		_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
		must(t, err)
		t.Fatal("selected process exit boundary was not reached")
	}

	for _, at := range []string{"archive-before-install", "conflict-before-install"} {
		t.Run(at, func(t *testing.T) {
			root := t.TempDir()
			exe, err := os.Executable()
			must(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit048WindowsPreservedBasisRecovery$", "-test.v")
			cmd.Env = append(os.Environ(), "ST_AUDIT048_CHILD_ROOT="+root, "ST_AUDIT048_CHILD_BOUNDARY="+at)
			output, err := cmd.CombinedOutput()
			t.Logf("child output:\n%s", output)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
				t.Fatalf("child did not reach requested boundary: %v", err)
			}
			f, database := stage10NativeFolder(t, root)
			if at == "archive-before-install" {
				cfg := f.FolderConfiguration
				cfg.Versioning.Type = "simple"
				cfg.Versioning.Params = map[string]string{"keep": "5"}
				f.FolderConfiguration = cfg
				v, err := versioner.New(cfg)
				must(t, err)
				f.versioner = v
			}
			f.MaxConflicts = 5
			pending, err := f.hasInstallIntents()
			must(t, err)
			if !pending {
				t.Fatal("fixture missing installation intent")
			}
			must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
			if _, err := f.mtimefs.Lstat("image"); !fs.IsNotExist(err) {
				t.Fatalf("fixture did not move old object: %v", err)
			}
			retainedOld := func() bool {
				found := false
				must(t, filepath.WalkDir(filepath.Join(root, "files"), func(path string, entry os.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if !entry.IsDir() {
						data, err := os.ReadFile(path)
						if err != nil {
							return err
						}
						if string(data) == "old!" {
							found = true
						}
					}
					return nil
				}))
				return found
			}
			if !retainedOld() {
				t.Fatal("fixture missing preserved old bytes")
			}
			if err := f.reconcileBeforeMutation(t.Context()); err != nil {
				t.Fatalf("048-3: recovery could not resolve intact preserved basis and prepared target: %v", err)
			}
			if !retainedOld() {
				t.Fatal("048-3: old bytes lost during recovery")
			}
			local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, "image")
			must(t, err)
			if !ok || local.IsDeleted() || len(local.Blocks) != 1 {
				t.Fatal("048-3: missing recovered index")
			}
			oldHash, newHash := sha256.Sum256([]byte("old!")), sha256.Sum256([]byte("new!"))
			switch string(local.Blocks[0].Hash) {
			case string(oldHash[:]):
				must(t, equalContents(f.mtimefs, "image", []byte("old!")))
				must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
			case string(newHash[:]):
				must(t, equalContents(f.mtimefs, "image", []byte("new!")))
			default:
				t.Fatal("048-3: unexpected indexed bytes")
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("048-3: resolvable recovery retained intent")
			}
			before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			must(t, f.reconcileBeforeMutation(t.Context()))
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if after != before {
				t.Fatal("048-3: recovery not idempotent")
			}
		})
	}
}
