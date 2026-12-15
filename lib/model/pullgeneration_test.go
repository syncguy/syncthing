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
	"io"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestSamePullGeneration(t *testing.T) {
	a := protocol.FileInfo{
		Name:    "image",
		Size:    17,
		Version: protocol.Vector{}.Update(1),
		Blocks:  []protocol.BlockInfo{{Size: 17, Hash: []byte{1}}},
	}
	for _, tc := range []struct {
		name   string
		change func(*protocol.FileInfo)
		same   bool
	}{
		{"provider sequence", func(b *protocol.FileInfo) { b.Sequence++ }, true},
		{"weak enrichment", func(b *protocol.FileInfo) { b.Blocks[0].WeakHash = 123; b.Blocks[0].WeakHashLocal = true }, true},
		{"transient flags", func(b *protocol.FileInfo) { b.LocalFlags |= protocol.FlagLocalGlobal | protocol.FlagLocalNeeded }, true},
		{"version", func(b *protocol.FileInfo) { b.Version = protocol.Vector{}.Update(2) }, false},
		{"strong hash", func(b *protocol.FileInfo) { b.Blocks[0].Hash = []byte{2} }, false},
		{"block length", func(b *protocol.FileInfo) { b.Blocks[0].Size-- }, false},
		{"block width", func(b *protocol.FileInfo) { b.RawBlockSize = 2 * protocol.MinBlockSize }, false},
		{"size", func(b *protocol.FileInfo) { b.Size++ }, false},
		{"mtime", func(b *protocol.FileInfo) { b.ModifiedNs++ }, false},
		{"permissions", func(b *protocol.FileInfo) { b.Permissions = 0o600 }, false},
		{"previous hash", func(b *protocol.FileInfo) { b.PreviousBlocksHash = []byte{3} }, false},
		{"deleted", func(b *protocol.FileInfo) { b.Deleted = true }, false},
		{"ignored", func(b *protocol.FileInfo) { b.LocalFlags |= protocol.FlagLocalIgnored }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := a
			b.Blocks = slices.Clone(a.Blocks)
			tc.change(&b)
			if got := samePullGeneration(a, b); got != tc.same {
				t.Fatalf("same=%t, want %t", got, tc.same)
			}
		})
	}
}

type generationTestReader struct {
	global, local       protocol.FileInfo
	hasGlobal, hasLocal bool
	globalErr, localErr error
}

func (r generationTestReader) GetGlobalFile(_, _ string) (protocol.FileInfo, bool, error) {
	return r.global, r.hasGlobal, r.globalErr
}

func (r generationTestReader) GetDeviceFile(_ string, _ protocol.DeviceID, _ string) (protocol.FileInfo, bool, error) {
	return r.local, r.hasLocal, r.localErr
}

func TestCheckPullGeneration(t *testing.T) {
	target := protocol.FileInfo{Name: "image", Version: protocol.Vector{}.Update(1)}
	basis := protocol.FileInfo{Name: "image"}
	normal := generationTestReader{global: target, local: basis, hasGlobal: true, hasLocal: true}
	injected := errors.New("database failure")
	for _, tc := range []struct {
		name   string
		change func(*generationTestReader)
		want   error
	}{
		{"unchanged", func(*generationTestReader) {}, nil},
		{"missing global", func(r *generationTestReader) { r.hasGlobal = false }, errPullGenerationChanged},
		{"deleted global", func(r *generationTestReader) { r.global.Deleted = true }, errPullGenerationChanged},
		{"changed global", func(r *generationTestReader) { r.global.Version = protocol.Vector{}.Update(2) }, errPullGenerationChanged},
		{"missing local", func(r *generationTestReader) { r.hasLocal = false }, errPullGenerationChanged},
		{"changed local", func(r *generationTestReader) { r.local.ModifiedNs++ }, errPullGenerationChanged},
		{"global error", func(r *generationTestReader) { r.globalErr = injected }, injected},
		{"local error", func(r *generationTestReader) { r.localErr = injected }, injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := normal
			tc.change(&r)
			if err := checkPullGeneration(t.Context(), r, "folder", target, basis, true); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := checkPullGeneration(ctx, normal, "folder", target, basis, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected cancellation, got %v", err)
	}
}

func TestPerformFinishGuardPreservesDestination(t *testing.T) {
	for _, existing := range []bool{false, true} {
		_, f := setupSendReceiveFolder(t)
		ffs := f.Filesystem()
		const name = "image"
		temp := fs.TempName(name)
		var cur protocol.FileInfo
		if existing {
			writeFile(t, ffs, name, []byte("old"))
			must(t, f.scanSubdirs(t.Context(), nil))
			var ok bool
			var err error
			cur, ok, err = f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			if err != nil || !ok {
				t.Fatalf("Local basis: %t, %v", ok, err)
			}
		}
		writeFile(t, ffs, temp, []byte("new"))
		target := protocol.FileInfo{Name: name, Size: 3, Permissions: 0o644}
		updates := make(chan dbUpdateJob, 1)
		scans := make(chan string, 1)
		calls := 0
		err := f.performFinishWithReceipt(target, cur, existing, temp, updates, scans, nil, func() error {
			calls++
			return errPullGenerationChanged
		})
		if !errors.Is(err, errPullGenerationChanged) || calls != 1 || len(updates) != 0 {
			t.Fatalf("guard calls=%d updates=%d err=%v", calls, len(updates), err)
		}
		if _, err := ffs.Stat(temp); err != nil {
			t.Fatalf("Temp not preserved: %v", err)
		}
		if existing {
			fd, err := ffs.Open(name)
			must(t, err)
			data, err := io.ReadAll(fd)
			fd.Close()
			must(t, err)
			if string(data) != "old" {
				t.Fatalf("Destination changed: %q", data)
			}
		} else if _, err := ffs.Stat(name); !fs.IsNotExist(err) {
			t.Fatalf("Unexpected destination: %v", err)
		}
	}
}

func TestPullGenerationMissingDestination(t *testing.T) {
	_, f := setupSendReceiveFolder(t)
	const name = "image"
	basis := protocol.FileInfo{Name: name, Size: 3}
	target := basis
	target.Version = protocol.Vector{}.Update(1)
	writeFile(t, f.mtimefs, fs.TempName(name), []byte("new"))
	updates := make(chan dbUpdateJob, 1)
	scans := make(chan string, 1)
	receipt := &fileIndexReceipt{verifyGeneration: true}
	err := f.performFinishWithReceipt(target, basis, true, fs.TempName(name), updates, scans, receipt, func() error { return nil })
	if !errors.Is(err, errRollingBasisModified) || len(updates) != 0 || receipt.journalKey != "" {
		t.Fatalf("missing indexed destination: err=%v updates=%d journal=%q", err, len(updates), receipt.journalKey)
	}
	if _, err := f.mtimefs.Lstat(fs.TempName(name)); err != nil {
		t.Fatal("temporary file lost:", err)
	}
	if _, err := f.mtimefs.Lstat(name); !fs.IsNotExist(err) {
		t.Fatal("local deletion overwritten:", err)
	}
}

func TestPullGenerationAfterCommit(t *testing.T) {
	for _, newer := range []bool{false, true} {
		_, f := setupSendReceiveFolder(t)
		f.DisableFsync = true
		const name = "image"
		installed := protocol.FileInfo{Name: name, Size: 0, Version: protocol.Vector{}.Update(device1.Short())}
		global := installed
		if newer {
			global.Version = global.Version.Copy().Update(device1.Short())
		}
		must(t, f.db.Update(f.folderID, device1, []protocol.FileInfo{global}))
		actual, ok, err := f.db.GetGlobalFile(f.folderID, name)
		must(t, err)
		if !ok || actual.Version.Equal(installed.Version) == newer {
			t.Fatal("fixture has incorrect global generation")
		}
		select {
		case <-f.pullScheduled:
		default:
		}
		writeFile(t, f.mtimefs, name, nil)
		jobs := make(chan dbUpdateJob, 1)
		jobs <- dbUpdateJob{file: installed, jobType: dbUpdateHandleFile, receipt: &fileIndexReceipt{verifyGeneration: true, installed: time.Now()}}
		close(jobs)
		count, err := f.dbUpdaterRoutine(jobs, make(chan string, 1), func() {})
		must(t, err)
		if count != 1 {
			t.Fatal("installed version not committed")
		}
		local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok || !local.Version.Equal(installed.Version) {
			t.Fatal("committed the wrong version")
		}
		scheduled := false
		select {
		case <-f.pullScheduled:
			scheduled = true
		default:
		}
		if scheduled != newer {
			t.Fatalf("post-commit pull=%t want=%t", scheduled, newer)
		}
	}
}

// Exercise the real install and DB publication path. A new global generation
// after the final guard must not replace the receipt of the bytes installed.
type generationAfterRenameFS struct {
	fs.Filesystem
	from, to string
	after    func() error
}

func (f *generationAfterRenameFS) Rename(from, to string) error {
	if err := f.Filesystem.Rename(from, to); err != nil {
		return err
	}
	if from == f.from && to == f.to {
		return f.after()
	}
	return nil
}

func TestPullGenerationDuringRename(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	f.DisableFsync = true
	const name = "image"
	temp := fs.TempName(name)
	payload := []byte("first")
	hash := sha256.Sum256(payload)
	target := protocol.FileInfo{
		Name: name, Size: int64(len(payload)), RawBlockSize: protocol.MinBlockSize,
		Version: protocol.Vector{}.Update(device1.Short()),
		Blocks:  []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}},
	}
	must(t, f.db.Update(f.folderID, device1, []protocol.FileInfo{target}))
	target, ok, err := f.db.GetGlobalFile(f.folderID, name)
	must(t, err)
	if !ok {
		t.Fatal("missing global target")
	}
	newer := target
	newer.Version = target.Version.Copy().Update(device1.Short())
	writeFile(t, f.mtimefs, temp, payload)
	snapshot, err := f.mtimefs.Lstat(temp)
	must(t, err)
	select {
	case <-f.pullScheduled:
	default:
	}
	calls := 0
	original := f.mtimefs
	f.mtimefs = &generationAfterRenameFS{Filesystem: original, from: temp, to: name, after: func() error {
		calls++
		return f.db.Update(f.folderID, device1, []protocol.FileInfo{newer})
	}}
	defer func() { f.mtimefs = original }()
	jobs := make(chan dbUpdateJob, 1)
	scans := make(chan string, 8)
	receipt := &fileIndexReceipt{verifyGeneration: true}
	must(t, f.performFinishWithReceipt(target, protocol.FileInfo{}, false, temp, jobs, scans, receipt, func() error {
		return checkPullGeneration(t.Context(), f.db, f.folderID, target, protocol.FileInfo{}, false)
	}, snapshot))
	if calls != 1 || len(jobs) != 1 || receipt.journalKey == "" {
		t.Fatalf("wrong installation boundary: calls=%d jobs=%d journal=%q", calls, len(jobs), receipt.journalKey)
	}
	close(jobs)
	count, err := f.dbUpdaterRoutine(jobs, scans, func() {})
	must(t, err)
	if count != 1 {
		t.Fatal("installed generation not committed")
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("wrong installed generation")
	}
	must(t, equalContents(f.mtimefs, name, payload))
	select {
	case <-f.pullScheduled:
	default:
		t.Fatal("new generation did not schedule another pull")
	}
	global, ok, err := f.db.GetGlobalFile(f.folderID, name)
	must(t, err)
	if !ok || !global.Version.Equal(newer.Version) {
		t.Fatal("newer global generation lost")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("committed intent not cleared")
	}
}

// Reject an obsolete global generation before mutating the indexed basis,
// then install the actual latest generation through the same receipt path.
func TestPullGenerationBeforeInstall(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	f.DisableFsync = true
	const name = "image"
	temp := fs.TempName(name)
	writeFile(t, f.mtimefs, name, []byte("old"))
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok {
		t.Fatal("missing indexed basis")
	}
	target := basis
	target.Version = basis.Version.Copy().Update(device1.Short())
	payload := []byte("new")
	hash := sha256.Sum256(payload)
	target.Blocks = []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}}
	target.BlocksHash = nil
	must(t, f.db.Update(f.folderID, device1, []protocol.FileInfo{target}))
	target, ok, err = f.db.GetGlobalFile(f.folderID, name)
	must(t, err)
	if !ok || target.Version.Equal(basis.Version) {
		t.Fatal("missing remote generation")
	}
	newer := target
	newer.Version = target.Version.Copy().Update(device1.Short())
	must(t, f.db.Update(f.folderID, device1, []protocol.FileInfo{newer}))
	writeFile(t, f.mtimefs, temp, payload)
	snapshot, err := f.mtimefs.Lstat(temp)
	must(t, err)
	jobs := make(chan dbUpdateJob, 1)
	scans := make(chan string, 8)
	receipt := &fileIndexReceipt{verifyGeneration: true}
	err = f.performFinishWithReceipt(target, basis, true, temp, jobs, scans, receipt, func() error {
		return checkPullGeneration(t.Context(), f.db, f.folderID, target, basis, true)
	}, snapshot)
	if !errors.Is(err, errPullGenerationChanged) || len(jobs) != 0 || receipt.journalKey != "" {
		t.Fatalf("obsolete install: err=%v jobs=%d journal=%q", err, len(jobs), receipt.journalKey)
	}
	must(t, equalContents(f.mtimefs, name, []byte("old")))
	must(t, equalContents(f.mtimefs, temp, payload))
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || !samePullGeneration(local, basis) {
		t.Fatal("obsolete attempt changed local index")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("obsolete attempt left intent")
	}
	newer, ok, err = f.db.GetGlobalFile(f.folderID, name)
	must(t, err)
	if !ok || newer.Version.Equal(target.Version) {
		t.Fatal("latest generation missing")
	}
	receipt = &fileIndexReceipt{verifyGeneration: true}
	must(t, f.performFinishWithReceipt(newer, basis, true, temp, jobs, scans, receipt, func() error {
		return checkPullGeneration(t.Context(), f.db, f.folderID, newer, basis, true)
	}, snapshot))
	close(jobs)
	count, err := f.dbUpdaterRoutine(jobs, scans, func() {})
	must(t, err)
	if count != 1 {
		t.Fatal("latest generation not committed")
	}
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || !sameInstallGeneration(local, newer) {
		t.Fatal("latest generation not installed")
	}
	must(t, equalContents(f.mtimefs, name, payload))
	pending, err = f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("committed intent not cleared")
	}
}
