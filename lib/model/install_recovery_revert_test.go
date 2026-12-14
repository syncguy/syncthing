// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

// Exercise the actual folder event loop and the public Revert path.
// Ambiguous installation must prevent other local index mutations;
// completing recovery must allow the same operation again.
func TestInstallRecoveryRevertBarrier(t *testing.T) {
	m, f, stopConfig := setupROFolder(t)
	defer stopConfig()
	defer cleanupModel(m)
	const path = "image"
	const independent = "local-only"
	oldData, newData, thirdData := []byte("old!"), []byte("new!"), []byte("else")
	otherData := []byte("independent receive-only change")
	writeFile(t, f.mtimefs, path, oldData)
	writeFile(t, f.mtimefs, independent, otherData)
	must(t, m.ScanFolder("ro"))
	basis, ok, err := m.CurrentFolderFile("ro", path)
	must(t, err)
	if !ok || !basis.IsReceiveOnlyChanged() {
		t.Fatal("missing receive-only basis")
	}
	other, ok, err := m.CurrentFolderFile("ro", independent)
	must(t, err)
	if !ok || !other.IsReceiveOnlyChanged() {
		t.Fatal("missing independent receive-only change")
	}
	target := basis
	target.LocalFlags = 0
	target.Version = basis.Version.Copy().Update(device1.Short())
	target.Sequence = 0
	hash := sha256.Sum256(newData)
	target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: hash[:]}}
	target.BlocksHash = protocol.BlocksHash(target.Blocks)
	must(t, f.doInSync(func(context.Context) error {
		writeFile(t, f.mtimefs, path, thirdData)
		must(t, f.mtimefs.Chtimes(path, basis.ModTime(), basis.ModTime()))
		_, err := f.recordInstallIntent(target, basis, true, fs.TempName(path))
		return err
	}))
	before, err := m.sdb.GetDeviceSequence("ro", protocol.LocalDeviceID)
	must(t, err)
	called := false
	err = f.doInSync(func(context.Context) error {
		called = true
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "installation state ambiguous") || called {
		t.Fatalf("doInSync bypassed recovery barrier: called=%t err=%v", called, err)
	}
	m.Revert("ro")
	must(t, equalContents(f.mtimefs, independent, otherData))
	must(t, equalContents(f.mtimefs, path, thirdData))
	after, err := m.sdb.GetDeviceSequence("ro", protocol.LocalDeviceID)
	must(t, err)
	if after != before {
		t.Fatal("blocked Revert modified local index")
	}
	pending, err := f.hasInstallIntents()
	must(t, err)
	if !pending {
		t.Fatal("blocked Revert discarded intent")
	}

	// Restore verified target bytes, not the journal. The next operation
	// must reconcile normally and then allow the independent Revert.
	writeFile(t, f.mtimefs, path, newData)
	must(t, f.mtimefs.Chtimes(path, target.ModTime(), target.ModTime()))
	must(t, f.doInSync(func(context.Context) error { return nil }))
	pending, err = f.hasInstallIntents()
	must(t, err)
	if pending {
		t.Fatal("verified recovery retained intent")
	}
	local, ok, err := m.CurrentFolderFile("ro", path)
	must(t, err)
	if !ok || !sameInstallGeneration(local, target) {
		t.Fatal("recovery did not install target generation")
	}
	m.Revert("ro")
	if _, err := f.mtimefs.Lstat(independent); !fs.IsNotExist(err) {
		t.Fatalf("Revert did not resume after recovery: %v", err)
	}
	must(t, equalContents(f.mtimefs, path, newData))
}
