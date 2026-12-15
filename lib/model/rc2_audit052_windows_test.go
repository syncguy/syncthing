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
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type audit052ChildCrashFS struct {
	fs.Filesystem
	child string
}

func (f *audit052ChildCrashFS) Remove(name string) error {
	err := f.Filesystem.Remove(name)
	if err == nil && filepath.Clean(name) == f.child {
		stage10ExitAt("dependent-child-removed")
	}
	return err
}

func TestAudit052WindowsDirectoryDependencyRecovery(t *testing.T) {
	const parent = "P"
	x, y, unrelated := filepath.Join(parent, "x"), filepath.Join(parent, "y"), filepath.Join("P2", "x")
	payload, control := []byte("same payload"), []byte("unrelated payload")
	if root := os.Getenv("ST_AUDIT052_DIR_CHILD_ROOT"); root != "" {
		f, database := stage10NativeFolder(t, root)
		must(t, f.mtimefs.MkdirAll(parent, 0o755))
		must(t, f.mtimefs.MkdirAll("P2", 0o755))
		writeFile(t, f.mtimefs, x, payload)
		writeFile(t, f.mtimefs, y, payload)
		writeFile(t, f.mtimefs, unrelated, control)
		for _, name := range []string{parent, x, y, "P2", unrelated} {
			info, err := f.mtimefs.Lstat(name)
			must(t, err)
			local, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			local.Version = protocol.Vector{}.Update(myID.Short())
			if info.IsRegular() {
				data := payload
				if name == unrelated {
					data = control
				}
				h := sha256.Sum256(data)
				local.RawBlockSize = protocol.MinBlockSize
				local.Blocks = []protocol.BlockInfo{{Size: len(data), Hash: h[:]}}
				local.BlocksHash = protocol.BlocksHash(local.Blocks)
			}
			must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{local}))
		}
		getLocal := func(name string) protocol.FileInfo {
			info, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok {
				t.Fatalf("missing local %s", name)
			}
			return info
		}
		basis := getLocal(parent)
		target := getLocal(x)
		target.Name = parent
		target.Version = basis.Version.Copy().Update(device1.Short())
		target.Sequence = 3
		deletedX, deletedY := getLocal(x), getLocal(y)
		deletedX.Version = deletedX.Version.Copy()
		deletedX.SetDeleted(device1.Short())
		deletedX.Sequence = 1
		deletedY.Version = deletedY.Version.Copy()
		deletedY.SetDeleted(device1.Short())
		deletedY.Sequence = 2
		must(t, database.Update(f.folderID, device1, []protocol.FileInfo{deletedX, deletedY, target}))
		target, ok, err := database.GetGlobalFile(f.folderID, parent)
		must(t, err)
		if !ok || target.Type != protocol.FileInfoTypeFile {
			t.Fatal("missing desired parent generation")
		}

		temp := fs.TempName(parent)
		writeFile(t, f.mtimefs, temp, payload)
		fd, err := f.mtimefs.OpenFile(temp, fs.OptReadWrite, 0o600)
		must(t, err)
		must(t, fd.Sync())
		must(t, fd.Close())
		tempInfo, err := f.mtimefs.Lstat(temp)
		must(t, err)
		if os.Getenv("ST_AUDIT052_DIR_MODE") == "stale-untouched" {
			f.db = &stage10CrashDB{DB: database, at: "putkv"}
		} else {
			f.mtimefs = &audit052ChildCrashFS{Filesystem: f.mtimefs, child: x}
		}
		jobs := make(chan dbUpdateJob, 8)
		scans := make(chan string, 16)
		receipt := &fileIndexReceipt{attemptID: 1, dependencyContext: t.Context()}
		must(t, f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, nil, tempInfo))
		t.Fatal("child-removal exit boundary was not reached")
	}

	for _, mode := range []string{"authorized", "stale-untouched", "stale-partial"} {
		t.Run(mode, func(t *testing.T) {
			audit052DirectoryRestart(t, mode, parent, x, y, unrelated, payload, control)
		})
	}
}

func audit052DirectoryRestart(t *testing.T, mode, parent, x, y, unrelated string, payload, control []byte) {
	t.Helper()
	root := t.TempDir()
	exe, err := os.Executable()
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit052WindowsDirectoryDependencyRecovery$", "-test.v")
	cmd.Env = append(os.Environ(), "ST_AUDIT052_DIR_CHILD_ROOT="+root, "ST_AUDIT052_DIR_MODE="+mode)
	output, err := cmd.CombinedOutput()
	t.Logf("child output:\n%s", output)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
		t.Fatalf("child did not exit at removal boundary: %v", err)
	}

	f, database := stage10NativeFolder(t, root)
	pending, err := f.hasInstallIntents()
	must(t, err)
	if !pending {
		t.Fatal("partial child removal lost durable intent")
	}
	if mode != "authorized" {
		name := y
		if mode == "stale-untouched" {
			name = x
			must(t, equalContents(f.mtimefs, x, payload))
		}
		current, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok || current.IsDeleted() {
			t.Fatal("missing original child generation")
		}
		current.Version = current.Version.Copy().Update(device1.Short()).Update(device1.Short())
		current.Sequence = 4
		must(t, database.Update(f.folderID, device1, []protocol.FileInfo{current}))
		global, ok, err := database.GetGlobalFile(f.folderID, name)
		must(t, err)
		if !ok || global.IsDeleted() || !sameInstallGeneration(global, current) {
			t.Fatal("fixture did not supersede planned deletion")
		}
		err = f.reconcileBeforeMutation(t.Context())
		pending, pendingErr := f.hasInstallIntents()
		must(t, pendingErr)
		must(t, equalContents(f.mtimefs, y, payload))
		must(t, equalContents(f.mtimefs, unrelated, control))
		must(t, equalContents(f.mtimefs, fs.TempName(parent), payload))
		if mode == "stale-untouched" {
			must(t, err)
			if pending {
				t.Fatal("056: untouched stale plan still blocking reconciliation")
			}
			must(t, equalContents(f.mtimefs, x, payload))
			must(t, f.reconcileBeforeMutation(t.Context()))
			t.Log("AUDIT056 stale untouched plan cancelled; both descendants and temp retained")
		} else {
			if err == nil || !pending {
				t.Fatal("056: partially executed stale plan lost its protection")
			}
			if _, err := f.mtimefs.Lstat(x); !fs.IsNotExist(err) {
				t.Fatal("fixture missing first completed deletion")
			}
			t.Log("AUDIT056 stale partial plan refused; surviving descendant and temp retained")
		}
		return
	}
	if _, err := f.mtimefs.Lstat(x); !fs.IsNotExist(err) {
		t.Fatalf("first child not removed: %v", err)
	}
	must(t, equalContents(f.mtimefs, y, payload))
	must(t, equalContents(f.mtimefs, unrelated, control))
	must(t, equalContents(f.mtimefs, fs.TempName(parent), payload))
	first, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, x)
	must(t, err)
	if !ok || first.IsDeleted() {
		t.Fatal("fixture must exit before first child tombstone")
	}
	controlBefore, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, unrelated)
	must(t, err)
	if !ok {
		t.Fatal("missing unrelated index")
	}
	must(t, f.reconcileBeforeMutation(t.Context()))
	must(t, equalContents(f.mtimefs, parent, payload))
	must(t, equalContents(f.mtimefs, unrelated, control))
	for _, name := range []string{parent, x, y} {
		local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		global, found, err := database.GetGlobalFile(f.folderID, name)
		must(t, err)
		if !ok || !found || !sameInstallGeneration(local, global) || local.IsDeleted() != (name != parent) {
			t.Fatalf("wrong recovered generation: %s", name)
		}
	}
	controlAfter, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, unrelated)
	must(t, err)
	if !ok || !sameInstallGeneration(controlBefore, controlAfter) || controlBefore.Sequence != controlAfter.Sequence {
		t.Fatal("unrelated index changed")
	}
	for needed, err := range itererr.Zip(database.AllNeededGlobalFiles(f.folderID, protocol.LocalDeviceID, f.Order, 0, 0)) {
		must(t, err)
		t.Fatalf("unexpected Need after recovery: %s", needed.Name)
	}
	pending, err = f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("intent retained after complete dependency recovery")
	}
	before, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
	must(t, err)
	must(t, f.reconcileBeforeMutation(t.Context()))
	after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
	must(t, err)
	if before != after {
		t.Fatal("repeated recovery changed index sequence")
	}
	t.Log("AUDIT052 child deletion restart: bytes, Need=0, intent=0, unrelated P2/x preserved")
}
