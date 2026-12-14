// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

// A and B have the same indexed BlocksHash but the actual A was changed
// without a detectable metadata change. The ordinary copier must reject
// its bytes, and a failed network pull must not allow deferred deletion.
func TestPullRenameVerifiedFallback(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	f.WeakHashMinSizeMiB = 0
	f.BlockIndexing = true
	const source, destination = "old-image", "new-image"
	expected, modified := []byte("old!"), []byte("bad!")
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.BlocksHash) == 0 {
		t.Fatal("missing source block index")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	conn := addFakeConn(m, device1, f.ID)
	target := basis
	target.Name = destination
	target.Version = protocol.Vector{}.Update(device1.Short())
	target.Sequence = 2
	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	deleted.Sequence = 1
	must(t, m.Index(conn, &protocol.Index{Folder: f.ID, Files: []protocol.FileInfo{deleted, target}}))

	fail := errors.New("injected network failure")
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return nil, fail
	})
	scans := make(chan string, 32)
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, source, modified))
	if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) {
		t.Fatalf("unverified target installed: %v", err)
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || !sameInstallGeneration(local, basis) {
		t.Fatal("deferred deletion lost source index")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("failed block transfer began installation")
	}
	if conn.RequestCallCount() == 0 {
		t.Fatal("ordinary verified transfer did not request replacement bytes")
	}
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return expected, nil
	})
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	must(t, equalContents(f.mtimefs, destination, expected))
	must(t, equalContents(f.mtimefs, source, modified))
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, destination)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("verified target not committed")
	}
	// Restore the indexed source generation so ordinary deletion has
	// the original basis. Concurrent external writers are stage 6.
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))
	_, err = f.pullerIteration(t.Context(), scans)
	must(t, err)
	if _, err := f.mtimefs.Lstat(source); !fs.IsNotExist(err) {
		t.Fatalf("confirmed target did not unblock source deletion: %v", err)
	}
	local, ok, err = f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || !local.IsDeleted() {
		t.Fatal("missing source tombstone")
	}
	must(t, equalContents(f.mtimefs, destination, expected))
}

// The old case-only shortcut trusted the index even when the actual
// source had changed without a detectable size or timestamp change.
func TestPullCaseOnlyRenameRejectsChangedSource(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	const source, destination = "old-image", "OLD-IMAGE"
	expected, modified := []byte("old!"), []byte("bad!")
	writeFile(t, f.mtimefs, source, expected)
	must(t, f.scanSubdirs(t.Context(), nil))
	basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, source)
	must(t, err)
	if !ok || len(basis.Blocks) == 0 {
		t.Fatal("missing indexed source")
	}
	info, err := f.mtimefs.Lstat(source)
	must(t, err)
	writeFile(t, f.mtimefs, source, modified)
	must(t, f.mtimefs.Chtimes(source, info.ModTime(), info.ModTime()))

	deleted := basis
	deleted.Version = basis.Version.Copy()
	deleted.SetDeleted(device1.Short())
	target := basis
	target.Name = destination
	target.Version = basis.Version.Copy().Update(device1.Short())
	jobs := make(chan dbUpdateJob, 4)
	scans := make(chan string, 32)
	err = f.renameFile(t.Context(), basis, deleted, target, jobs, scans)
	if !errors.Is(err, errModified) {
		t.Fatalf("case-only rename accepted source bytes that do not match SHA-256 or returned unrelated error: %v", err)
	}
	must(t, equalContents(f.mtimefs, source, modified))
	if _, err := f.mtimefs.Lstat(destination); !fs.IsNotExist(err) && !fs.IsErrCaseConflict(err) {
		t.Fatalf("unexpected destination after rejected rename: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatal("rejected rename submitted index jobs")
	}
}
