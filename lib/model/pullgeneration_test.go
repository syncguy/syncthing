// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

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
