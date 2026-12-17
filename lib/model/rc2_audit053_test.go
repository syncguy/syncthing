// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type audit053GuardFault struct {
	db.DB
	failAt int
	count  int
	fault  error
}

func (d *audit053GuardFault) PutKV(key string, data []byte) error {
	if strings.HasPrefix(key, "rh-rename-guard/v1/") {
		d.count++
		if d.count == d.failAt {
			return d.fault
		}
	}
	return d.DB.PutKV(key, data)
}

func audit053RenameData() (payload, a, b []byte) {
	for i := byte(1); i <= 3; i++ {
		payload = append(payload, bytes.Repeat([]byte{i}, protocol.MinBlockSize)...)
	}
	a, b = bytes.Clone(payload), bytes.Clone(payload)
	a[0] ^= 0xff
	b[protocol.MinBlockSize] ^= 0xff
	return
}

func audit053RenameFixture(t *testing.T, f *sendReceiveFolder, indexed bool) {
	t.Helper()
	f.BlockIndexing = indexed
	f.MaxConflicts = 5
	f.WeakHashMinSizeMiB = 0
	payload, a, b := audit053RenameData()
	for _, name := range []string{"old-a", "old-b"} {
		writeFile(t, f.mtimefs, name, payload)
	}
	must(t, f.scanSubdirs(t.Context(), nil))
	if !indexed {
		must(t, f.db.DropBlockIndex(f.folderID))
	}
	var remote []protocol.FileInfo
	var target protocol.FileInfo
	for i, name := range []string{"old-a", "old-b"} {
		basis, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok || len(basis.Blocks) != 3 || len(basis.BlocksHash) == 0 {
			t.Fatal("missing multiblock basis")
		}
		info, err := f.mtimefs.Lstat(name)
		must(t, err)
		data := a
		if i == 1 {
			data = b
		}
		writeFile(t, f.mtimefs, name, data)
		must(t, f.mtimefs.Chtimes(name, info.ModTime(), info.ModTime()))
		deleted := basis
		deleted.Version = basis.Version.Copy()
		deleted.SetDeleted(device1.Short())
		deleted.Sequence = int64(i + 1)
		remote = append(remote, deleted)
		target = basis
	}
	target.Name = "new-image"
	target.Version = protocol.Vector{}.Update(device1.Short())
	target.Sequence = 3
	remote = append(remote, target)
	conn := addFakeConn(&testModel{model: f.model, t: t}, device1, f.ID)
	conn.RequestCalls(func(_ context.Context, req *protocol.Request) ([]byte, error) {
		return payload[req.Offset : req.Offset+int64(req.Size)], nil
	})
	must(t, f.model.Index(conn, &protocol.Index{Folder: f.ID, Files: remote}))
}

func audit053CheckRenameRetained(t *testing.T, f *sendReceiveFolder) {
	t.Helper()
	payload, a, b := audit053RenameData()
	must(t, equalContents(f.mtimefs, "new-image", payload))
	for i, name := range []string{"old-a", "old-b"} {
		data := a
		if i == 1 {
			data = b
		}
		retained := equalContents(f.mtimefs, name, data) == nil
		for _, conflict := range existingConflicts(name, f.mtimefs) {
			retained = retained || equalContents(f.mtimefs, conflict, data) == nil
		}
		if !retained {
			t.Fatalf("locally modified source lost: %s", name)
		}
	}
}

func TestAudit053RenameProtectionFault(t *testing.T) {
	for _, indexed := range []bool{true, false} {
		for _, failAt := range []int{1, 2} {
			t.Run(fmt.Sprintf("index=%t/guard=%d", indexed, failAt), func(t *testing.T) {
				m, f := setupSendReceiveFolder(t)
				t.Cleanup(m.evCancel)
				audit053RenameFixture(t, f, indexed)
				fault := errors.New("injected rename guard write failure")
				wrapper := &audit053GuardFault{DB: f.db, fault: fault, failAt: failAt}
				f.db = wrapper
				scans := make(chan string, 64)
				_, err := f.pullerIteration(t.Context(), scans)
				if !errors.Is(err, fault) {
					t.Fatalf("guard failure not propagated: %v", err)
				}
				f.db = wrapper.DB
				_, a, b := audit053RenameData()
				must(t, equalContents(f.mtimefs, "old-a", a))
				must(t, equalContents(f.mtimefs, "old-b", b))
				if _, err := f.mtimefs.Lstat("new-image"); !fs.IsNotExist(err) {
					t.Fatalf("target installed without complete guard: %v", err)
				}
				_, err = f.pullerIteration(t.Context(), scans)
				must(t, err)
				audit053CheckRenameRetained(t, f)
				pending, err := f.hasInstallIntents()
				must(t, err)
				if pending {
					t.Fatal("retry left an install intent")
				}
			})
		}
	}
}

func TestAudit053DirectoryPreparationFailure(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	// Supply a known virtual capacity so the intended network-fault
	// fixture reaches preparation, rather than failing the space preflight.
	f.mtimefs = rollingUsageFS{Filesystem: f.mtimefs, usage: fs.Usage{Free: 1 << 40, Total: 1 << 40}}
	f.BlockIndexing = true
	f.WeakHashMinSizeMiB = 1
	f.MaxConflicts = 5
	parent, child := "P", filepath.Join("P", "a", "x")
	second, other := filepath.Join("P", "y"), filepath.Join("P2", "x")
	must(t, f.mtimefs.MkdirAll(filepath.Dir(child), 0o755))
	must(t, f.mtimefs.MkdirAll(filepath.Dir(other), 0o755))
	payload := make([]byte, 0, 2<<20)
	for i := byte(1); i <= 16; i++ {
		payload = append(payload, bytes.Repeat([]byte{i}, protocol.MinBlockSize)...)
	}
	modified := bytes.Clone(payload)
	modified[len(modified)-1] ^= 0xff
	writeFile(t, f.mtimefs, child, payload)
	writeFile(t, f.mtimefs, second, payload)
	writeFile(t, f.mtimefs, other, []byte("unrelated"))
	must(t, f.scanSubdirs(t.Context(), nil))
	get := func(name string) protocol.FileInfo {
		info, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		must(t, err)
		if !ok {
			t.Fatalf("missing %s", name)
		}
		return info
	}
	target := get(child)
	target.Name = parent
	parentBasis := get(parent)
	target.Version = parentBasis.Version.Copy().Update(device1.Short())
	target.Sequence = 4
	if !f.WeakHashEnabled(target.Size) {
		t.Fatal("fixture below configured threshold")
	}
	var remote []protocol.FileInfo
	for i, name := range []string{child, second, filepath.Dir(child)} {
		info := get(name)
		info.Version = info.Version.Copy()
		info.SetDeleted(device1.Short())
		info.Sequence = int64(i + 1)
		remote = append(remote, info)
		if name != filepath.Dir(child) {
			before, err := f.mtimefs.Lstat(name)
			must(t, err)
			writeFile(t, f.mtimefs, name, modified)
			must(t, f.mtimefs.Chtimes(name, before.ModTime(), before.ModTime()))
		}
	}
	remote = append(remote, target)
	conn := addFakeConn(m, device1, f.ID)
	conn.RequestCalls(func(context.Context, *protocol.Request) ([]byte, error) {
		return nil, errors.New("injected network failure before complete preparation")
	})
	must(t, m.Index(conn, &protocol.Index{Folder: f.ID, Files: remote}))
	scans := make(chan string, 64)
	_, err := f.pullerIteration(t.Context(), scans)
	must(t, err)
	if conn.RequestCallCount() == 0 {
		t.Fatal("fixture never exercised missing network block")
	}
	for _, name := range []string{child, second} {
		must(t, equalContents(f.mtimefs, name, modified))
		local := get(name)
		if local.IsDeleted() {
			t.Fatal("unprepared replacement deleted a descendant index")
		}
	}
	must(t, equalContents(f.mtimefs, other, []byte("unrelated")))
	info, err := f.mtimefs.Lstat(parent)
	must(t, err)
	pending, err := f.hasInstallIntents()
	must(t, err)
	if !info.IsDir() || pending {
		t.Fatal("incomplete target entered destructive installation")
	}
}
