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
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type audit056ReadFS struct {
	fs.Filesystem
	source string
	first  []byte
	reads  atomic.Int64
}

type audit056ReadFile struct {
	fs.File
	owner *audit056ReadFS
}

func (f *audit056ReadFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.source {
		return fd, err
	}
	return &audit056ReadFile{File: fd, owner: f}, nil
}

func (f *audit056ReadFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	if off == 0 && n == len(f.owner.first) && bytes.Equal(p[:n], f.owner.first) {
		f.owner.reads.Add(1)
	}
	return n, err
}

// Test both the different-list and late-deletion gaps on an observed
// stale source block, with Finder disabled and configured on.
func TestAudit056ObservedMismatchPreservesSource(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, late := range []bool{false, true} {
			for _, failWrite := range []bool{false, true} {
				t.Run(fmt.Sprintf("on=%t/late=%t/writeFault=%t", enabled, late, failWrite), func(t *testing.T) {
					m, f := setupSendReceiveFolder(t)
					t.Cleanup(m.evCancel)
					audit056ObservedMismatch(t, m, f, enabled, late, failWrite, nil)
				})
			}
		}
	}
}

func audit056ObservedMismatch(t *testing.T, m *testModel, f *sendReceiveFolder, enabled, late, failWrite bool, afterCommit func()) {
	t.Helper()
	f.BlockIndexing = true
	f.MaxConflicts = 5
	f.WeakHashMinSizeMiB = 0
	if enabled {
		f.WeakHashMinSizeMiB = 1
	}
	const source, destination = "old-image", "new-image"
	var original []byte
	for i := byte(1); i <= 8; i++ {
		original = append(original, bytes.Repeat([]byte{i}, protocol.MinBlockSize)...)
	}
	modified := bytes.Clone(original)
	modified[0] ^= 0xff
	payload := bytes.Clone(original)
	if !late {
		copy(payload[protocol.MinBlockSize:2*protocol.MinBlockSize], bytes.Repeat([]byte{99}, protocol.MinBlockSize))
	}
	writeFile(t, f.mtimefs, source, original)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.Blocks) != 8 {
		t.Fatal("fixture: missing indexed multiblock source")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))
	// The fake filesystem intentionally has no Usage implementation.
	// This scenario exercises source preservation, not unknown capacity.
	// Give the fixture an explicit capacity; production must still reject
	// unknown capacity before touching an RH temporary file.
	probe := &audit056ReadFS{Filesystem: rollingUsageFS{Filesystem: f.mtimefs, usage: fs.Usage{Free: 1 << 40, Total: 1 << 40}}, source: source, first: modified[:protocol.MinBlockSize]}
	f.mtimefs = probe

	target := basis
	target.Name = destination
	target.Version = protocol.Vector{}.Update(device1.Short())
	target.Sequence = 1
	target.Blocks = append([]protocol.BlockInfo(nil), basis.Blocks...)
	if !late {
		h := sha256.Sum256(payload[protocol.MinBlockSize : 2*protocol.MinBlockSize])
		target.Blocks[1].Hash = h[:]
		target.Blocks[1].WeakHash = 0
	}
	target.BlocksHash = protocol.BlocksHash(target.Blocks)
	if bytes.Equal(target.BlocksHash, basis.BlocksHash) != late {
		t.Fatal("fixture: wrong BlocksHash relation")
	}
	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	deleted.Sequence = 2
	conn := addFakeConn(m, device1, f.ID)
	var requestedFirst atomic.Bool
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		if req.Offset == 0 {
			requestedFirst.Store(true)
		}
		return payload[req.Offset : req.Offset+int64(req.Size)], nil
	})
	remote := []protocol.FileInfo{target}
	if !late {
		remote = append(remote, deleted)
	}
	must(t, m.Index(conn, &protocol.Index{Folder: f.ID, Files: remote, LastSequence: int64(len(remote))}))
	scans := make(chan string, 64)
	if failWrite {
		fault := errors.New("injected observed-source guard failure")
		wrapper := &audit053GuardFault{DB: f.db, fault: fault, failAt: 1}
		f.db = wrapper
		_, _ = f.pullerIteration(t.Context(), scans)
		if wrapper.count == 0 || probe.reads.Load() == 0 {
			t.Fatal("fixture did not inject the guard write failure")
		}
		must(t, equalContents(f.mtimefs, source, modified))
		if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) {
			t.Fatalf("destination installed without observed-source protection: %v", err)
		}
		f.db = wrapper.DB
		must(t, f.reconcileRenameGuards())
	}
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	if probe.reads.Load() == 0 || !requestedFirst.Load() {
		t.Fatal("fixture: no observed mismatch followed by network request")
	}
	must(t, equalContents(f.mtimefs, destination, payload))
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("fixture: correct target was not committed")
	}
	guard, err := f.readRenameGuard(source)
	must(t, err)
	if guard == nil || !guard.Observed {
		t.Fatal("observed source mismatch not recorded durably")
	}
	if afterCommit != nil {
		afterCommit()
	}
	if late {
		must(t, equalContents(f.mtimefs, source, modified))
		must(t, m.IndexUpdate(conn, &protocol.IndexUpdate{Folder: f.ID, Files: []protocol.FileInfo{deleted}, PrevSequence: 1, LastSequence: 2}))
	}
	for range 3 {
		_, err = f.pullerIteration(t.Context(), scans)
		must(t, err)
	}
	must(t, equalContents(f.mtimefs, destination, payload))
	retained := equalContents(f.mtimefs, source, modified) == nil
	for _, name := range existingConflicts(source, f.mtimefs) {
		retained = retained || equalContents(f.mtimefs, name, modified) == nil
	}
	if !retained {
		t.Fatal("056-A INVARIANT: verified destination committed but observed modified source bytes lost")
	}
}
