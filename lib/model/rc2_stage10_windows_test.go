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
	"strings"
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
	if d.at == "archive-before-receipt" && strings.Contains(string(data), `"ArchiveID":`) {
		stage10ExitAt(d.at)
	}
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
	if err == nil && (f.at == "rename" || f.at == "archive-after-install") && from == fs.TempName("image") && to == "image" {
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
	f.fs = cfg.Filesystem() // Keep native operations on the relocated test root.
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
		if kind := os.Getenv("ST_AUDIT048_CHILD_VERSIONER"); kind != "" {
			cfg := f.FolderConfiguration
			cfg.Versioning.Type = kind
			cfg.Versioning.FSPath = os.Getenv("ST_AUDIT048_CHILD_ARCHIVE_PATH")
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
		if at == "cross-volume-live-failure" {
			fault := errors.New("injected live installation failure")
			f.mtimefs = &caseRenameCrashFS{Filesystem: f.mtimefs, from: temp, to: name, fault: fault}
			if err := f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, &fileIndexReceipt{attemptID: 1}, nil, tempInfo); !errors.Is(err, fault) {
				t.Fatalf("expected live installation failure: %v", err)
			}
			stage10ExitAt(at)
		}
		must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, &fileIndexReceipt{attemptID: 1}, nil, tempInfo))
		close(jobs)
		_, err = f.dbUpdaterRoutine(jobs, scans, func() {})
		must(t, err)
		t.Fatal("selected process exit boundary was not reached")
	}

	for _, tc := range []struct {
		name  string
		at    string
		bad   string
		kind  string
		cross bool
	}{
		{"archive-before-install", "archive-before-install", "", "simple", false},
		{"conflict-before-install", "conflict-before-install", "", "", false},
		{"archive-missing", "archive-before-install", "missing", "simple", false},
		{"archive-replaced", "archive-before-install", "replaced", "simple", false},
		{"archive-equal-substitute", "archive-before-install", "equal", "simple", false},
		{"simple-before-receipt", "archive-before-receipt", "", "simple", false},
		{"simple-after-install", "archive-after-install", "", "simple", false},
		{"staggered-before-receipt", "archive-before-receipt", "", "staggered", false},
		{"staggered-before-install", "archive-before-install", "", "staggered", false},
		{"staggered-after-install", "archive-after-install", "", "staggered", false},
		{"trashcan-before-receipt", "archive-before-receipt", "", "trashcan", false},
		{"trashcan-before-install", "archive-before-install", "", "trashcan", false},
		{"trashcan-after-install", "archive-after-install", "", "trashcan", false},
		{"cross-volume-before-install", "archive-before-install", "", "simple", true},
		{"cross-volume-before-receipt", "archive-before-receipt", "", "simple", true},
		{"cross-volume-live-failure", "cross-volume-live-failure", "", "simple", true},
		{"cross-volume-live-equal-substitute", "cross-volume-live-failure", "equal", "simple", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := tc.at
			root := t.TempDir()
			archivePath := ""
			if tc.cross {
				second := os.Getenv("ST_AUDIT053_SECOND_VOLUME")
				if second == "" {
					t.Skip("NOT TESTED: no writable independent NTFS volume available")
				}
				var err error
				archivePath, err = os.MkdirTemp(second, "archive-")
				must(t, err)
				t.Cleanup(func() { must(t, os.RemoveAll(archivePath)) })
				workingFS := fs.NewFilesystem(fs.FilesystemTypeBasic, root)
				archiveFS := fs.NewFilesystem(fs.FilesystemTypeBasic, archivePath)
				wi, err := workingFS.Lstat(".")
				must(t, err)
				ai, err := archiveFS.Lstat(".")
				must(t, err)
				wid, err := fs.InstallObjectIdentity(workingFS, ".", wi)
				must(t, err)
				aid, err := fs.InstallObjectIdentity(archiveFS, ".", ai)
				must(t, err)
				if strings.Split(wid, ":")[1] == strings.Split(aid, ":")[1] {
					t.Skip("NOT TESTED: candidate archive volume has the same native NTFS volume ID")
				}
				t.Log("AUDIT053 independent native NTFS volume confirmed")
			}
			exe, err := os.Executable()
			must(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit048WindowsPreservedBasisRecovery$", "-test.v")
			cmd.Env = append(os.Environ(), "ST_AUDIT048_CHILD_ROOT="+root, "ST_AUDIT048_CHILD_BOUNDARY="+at, "ST_AUDIT048_CHILD_VERSIONER="+tc.kind, "ST_AUDIT048_CHILD_ARCHIVE_PATH="+archivePath)
			output, err := cmd.CombinedOutput()
			t.Logf("child output:\n%s", output)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
				t.Fatalf("child did not reach requested boundary: %v", err)
			}
			f, database := stage10NativeFolder(t, root)
			if tc.kind != "" {
				cfg := f.FolderConfiguration
				cfg.Versioning.Type = tc.kind
				cfg.Versioning.FSPath = archivePath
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
			if at == "archive-after-install" {
				must(t, equalContents(f.mtimefs, "image", []byte("new!")))
				if _, err := f.mtimefs.Lstat(fs.TempName("image")); !fs.IsNotExist(err) {
					t.Fatalf("fixture did not install target: %v", err)
				}
			} else {
				must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
				if _, err := f.mtimefs.Lstat("image"); !fs.IsNotExist(err) {
					t.Fatalf("fixture did not move old object: %v", err)
				}
			}
			retainedOld := func() bool {
				found := false
				walkRoot := filepath.Join(root, "files")
				if tc.cross {
					walkRoot = archivePath
				}
				must(t, filepath.WalkDir(walkRoot, func(path string, entry os.DirEntry, err error) error {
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
			if tc.cross && at == "archive-before-receipt" {
				before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				if err := f.reconcileBeforeMutation(t.Context()); err == nil {
					t.Fatal("cross-volume copy without sealed identity accepted")
				}
				pending, err := f.hasInstallIntents()
				must(t, err)
				after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				if !pending || after != before || !retainedOld() {
					t.Fatal("ambiguous cross-volume recovery lost evidence")
				}
				must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
				t.Log("AUDIT053 cross-volume unsealed copy retained, recovery blocked")
				return
			}
			if tc.bad != "" {
				var archive string
				walkRoot := filepath.Join(root, "files", ".stversions")
				retainedPath := filepath.Join(root, "retained-old")
				if tc.cross {
					walkRoot = archivePath
					retainedPath = filepath.Join(archivePath, "retained-old")
				}
				must(t, filepath.WalkDir(walkRoot, func(path string, entry os.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if !entry.IsDir() {
						archive = path
					}
					return nil
				}))
				if archive == "" {
					t.Fatal("no archive to invalidate")
				}
				// Preserve the original outside the versioner path.
				must(t, os.Rename(archive, retainedPath))
				replacement := []byte("bad!")
				if tc.bad == "equal" {
					replacement = []byte("old!")
				}
				if tc.bad != "missing" {
					must(t, os.WriteFile(archive, replacement, 0o600))
				}
				before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				for i := 0; i < 2; i++ {
					if err := f.reconcileBeforeMutation(t.Context()); err == nil {
						t.Fatal("unconfirmed archive accepted")
					}
				}
				must(t, equalContents(f.mtimefs, fs.TempName("image"), []byte("new!")))
				if _, err := f.mtimefs.Lstat("image"); !fs.IsNotExist(err) {
					t.Fatalf("unexpected installed file: %v", err)
				}
				pending, err := f.hasInstallIntents()
				must(t, err)
				after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
				must(t, err)
				if !pending || after != before {
					t.Fatal("ambiguous archive changed intent or sequence")
				}
				data, err := os.ReadFile(retainedPath)
				must(t, err)
				if string(data) != "old!" {
					t.Fatal("retained basis changed")
				}
				if tc.bad != "missing" {
					data, err = os.ReadFile(archive)
					must(t, err)
					if string(data) != string(replacement) {
						t.Fatal("substituted archive changed")
					}
				}
				return
			}
			beforeRecovery, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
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
			if after != before || before != beforeRecovery+1 {
				t.Fatal("048-3: recovery did not commit exactly once")
			}

			// Process independent Q through the real puller, with a
			// controlled BEP response rather than a second TCP process.
			q := local
			q.Name = "Q"
			q.Version = protocol.Vector{}.Update(device1.Short())
			q.Sequence = 1
			qData := []byte("next")
			qHash := sha256.Sum256(qData)
			q.Blocks = []protocol.BlockInfo{{Size: len(qData), Hash: qHash[:]}}
			q.BlocksHash = protocol.BlocksHash(q.Blocks)
			conn := addFakeConn(&testModel{model: f.model, t: t}, device1, f.ID)
			conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
				return qData, nil
			})
			must(t, f.model.Index(conn, &protocol.Index{Folder: f.ID, Files: []protocol.FileInfo{q}}))
			scans := make(chan string, 32)
			_, err = f.pullerIteration(t.Context(), scans)
			must(t, err)
			must(t, equalContents(f.mtimefs, "Q", qData))
			qLocal, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, "Q")
			must(t, err)
			if !ok || !sameInstallGeneration(qLocal, q) || conn.RequestCallCount() == 0 {
				t.Fatal("048-3: independent Q did not advance")
			}
			image, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, "image")
			must(t, err)
			if !ok || image.Sequence != local.Sequence {
				t.Fatal("048-3: duplicate commit of recovered image")
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("048-3: pending intent after Q")
			}
			t.Log("AUDIT052 independent Q advanced, recovered image committed once")
		})
	}
}
