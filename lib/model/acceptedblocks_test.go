// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestValidateAcceptedBlocks(t *testing.T) {
	const w = protocol.MinBlockSize
	target := protocol.FileInfo{
		Size: 2*w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w}, {Offset: w, Size: w}, {Offset: 2 * w, Size: 17},
		},
	}
	for _, tc := range []struct {
		name      string
		available []int
		ok        bool
	}{
		{"ordered", []int{0, 1, 2}, true},
		{"reordered", []int{2, 0, 1}, true},
		{"missing", []int{0, 2}, false},
		{"duplicate", []int{0, 0, 2}, false},
		{"negative", []int{-1, 1, 2}, false},
		{"outside", []int{0, 1, 3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateAcceptedBlocks(target, tc.available); (err == nil) != tc.ok {
				t.Fatalf("validation=%v, want success=%t", err, tc.ok)
			}
		})
	}
	if err := validateAcceptedBlocks(protocol.FileInfo{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := validateAcceptedBlocks(protocol.FileInfo{Blocks: []protocol.BlockInfo{{}}}, []int{0}); err != nil {
		t.Fatal(err)
	}

	wrong := target
	wrong.Size++
	if err := validateAcceptedBlocks(wrong, []int{0, 1, 2}); err == nil {
		t.Fatal("Accepted incorrect target size")
	}
	wrong = target
	wrong.Blocks = append([]protocol.BlockInfo(nil), target.Blocks...)
	wrong.Blocks[1].Offset++
	if err := validateAcceptedBlocks(wrong, []int{0, 1, 2}); err == nil {
		t.Fatal("Accepted incorrect block offset")
	}

	// Receive-encrypted blocks use their expanded width and byte size,
	// before the local metadata trailer is appended.
	const ew = w + 40
	encrypted := protocol.FileInfo{
		RawBlockSize: ew,
		Size:         ew + 100,
		Encrypted:    []byte{1},
		Blocks:       []protocol.BlockInfo{{Size: ew}, {Offset: ew, Size: 100}},
	}
	if err := validateAcceptedBlocks(encrypted, []int{1, 0}); err != nil {
		t.Fatal(err)
	}
}

func TestFinalCloseRejectsDuplicateAcceptedBlock(t *testing.T) {
	const w = protocol.MinBlockSize
	s := &sharedPullerState{
		fs:       fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
		tempName: "temp", ignorePerms: true, sparse: true,
		file: protocol.FileInfo{
			Size:   2 * w,
			Blocks: []protocol.BlockInfo{{Size: w}, {Offset: w, Size: w}},
		},
		copyTotal: 2, copyNeeded: 2,
	}
	s.startProducer()
	if _, err := s.tempFile(); err != nil {
		t.Fatal(err)
	}
	defer cleanupSharedPullerState(s)
	s.copyDone(s.file.Blocks[0])
	s.copyDone(s.file.Blocks[0])
	if !s.releaseProducer() {
		t.Fatal("Expected finisher")
	}
	if ok, err := s.finalClose(); !ok || err == nil {
		t.Fatalf("Duplicate accepted positions: closed=%t err=%v", ok, err)
	}
}

func TestAcceptedSourceProgress(t *testing.T) {
	const w = protocol.MinBlockSize
	file := protocol.FileInfo{Size: 6*w + 17}
	for i := 0; i < 7; i++ {
		size := w
		if i == 6 {
			size = 17
		}
		file.Blocks = append(file.Blocks, protocol.BlockInfo{Offset: int64(i * w), Size: size})
	}
	s := newSharedPullerState(file, nil, "test", "", file.Blocks[1:], []int{0}, false, false, protocol.FileInfo{}, false, false)
	s.startProducer()
	prefix := s.Available()
	if len(prefix) != 1 || cap(prefix) != 1 {
		t.Fatalf("Published prefix has mutable spare capacity: %v (cap %d)", prefix, cap(prefix))
	}
	for i, source := range []pullerSource{pullerNativeOrigin, pullerNativeOther, pullerZero, pullerFinderSame, pullerFinderShifted} {
		s.acceptCopy(file.Blocks[i+1], source)
	}
	if !s.reservePull(t.Context(), 17) {
		t.Fatal("Failed to reserve tail")
	}
	p := s.Progress()
	if p.BytesDone != 6*w || p.BytesTotal != 6*w+17 || p.PendingBytes != 17 {
		t.Fatalf("Incorrect pre-tail progress: %+v", p)
	}
	s.pullDone(file.Blocks[6])
	if s.releasePull(17) || !s.releaseProducer() {
		t.Fatal("Unexpected finisher election")
	}
	p = s.Progress()
	if p.BytesDone != file.Size || p.PendingBytes != 0 {
		t.Fatalf("Incorrect final progress: %+v", p)
	}
	sources := p.SourcesV1
	for _, source := range []PullerSource{sources.Temp, sources.NativeOrigin, sources.NativeOther, sources.Zero, sources.FinderSame, sources.FinderShifted} {
		if source.Blocks != 1 || source.Bytes != w {
			t.Fatalf("Incorrect full-block source: %+v", source)
		}
	}
	if sources.Network.Blocks != 1 || sources.Network.Bytes != 17 {
		t.Fatalf("Incorrect short-tail source: %+v", sources.Network)
	}
	if err := validateAcceptedBlocks(file, s.Available()); err != nil {
		t.Fatal(err)
	}
}
