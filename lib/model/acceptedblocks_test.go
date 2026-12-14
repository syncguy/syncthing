// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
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

func TestReusedPositionsBeforePublication(t *testing.T) {
	const w = protocol.MinBlockSize
	file := protocol.FileInfo{
		Size: w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w}, {Offset: w, Size: 17},
		},
	}
	for _, reused := range [][]int{{0, 0}, {-1}, {2}, {0, 1, 1}} {
		s := newSharedPullerState(file, nil, "test", "", nil, reused, false, false, protocol.FileInfo{}, false, false)
		if s.failed() == nil || len(s.Available()) != 0 || s.Progress().BytesDone != 0 || s.sources.Temp.Blocks != 0 {
			t.Fatalf("invalid reused prefix published: %v", reused)
		}
	}
	s := newSharedPullerState(file, nil, "test", "", nil, []int{1, 0}, false, false, protocol.FileInfo{}, false, false)
	if s.failed() != nil || len(s.positions) != 2 || s.positions[0] != 2 || s.positions[1] != 2 ||
		s.Progress().BytesDone != file.Size || s.sources.Temp.Blocks != 2 {
		t.Fatal("fully reused file not initialized")
	}
	if err := validateAcceptedBlocks(file, s.Available()); err != nil {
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
	ticket, err := s.reserveTicket(t.Context(), file.Blocks[6])
	if err != nil {
		t.Fatal(err)
	}
	p := s.Progress()
	if p.BytesDone != 6*w || p.BytesTotal != 6*w+17 || p.PendingBytes != 17 {
		t.Fatalf("Incorrect pre-tail progress: %+v", p)
	}
	if !s.beginTicket(ticket) {
		t.Fatal("ticket not admitted")
	}
	if s.completeTicket(t.Context(), ticket, pullResult{ok: true, source: pullerNetwork}) || !s.releaseProducer() {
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

func TestNetworkTicketAtomicCompletion(t *testing.T) {
	const w = protocol.MinBlockSize
	file := protocol.FileInfo{
		Size: w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w, Hash: []byte{1}}, {Offset: w, Size: 17, Hash: []byte{2}},
		},
	}
	for _, failed := range []bool{false, true} {
		s := newSharedPullerState(file, nil, "test", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
		s.bindFileContext(t.Context(), 1)
		s.startProducer()
		if !s.acceptCopy(file.Blocks[0], pullerNativeOther) {
			t.Fatal(s.failed())
		}
		ticket, err := s.reserveTicket(t.Context(), file.Blocks[1])
		if err != nil {
			t.Fatal(err)
		}
		if s.releaseProducer() {
			t.Fatal("producer elected finisher with a live ticket")
		}
		before := s.tickSnapshot()
		if before.progress.BytesDone != w || before.progress.PendingBytes != 17 || before.progress.Pulling != 1 || len(before.available) != 1 {
			t.Fatalf("before: %+v", before.progress)
		}
		if !s.beginTicket(ticket) || s.beginTicket(ticket) {
			t.Fatal("ticket did not admit exactly one consumer")
		}
		if failed {
			s.fail(errors.New("injected failure after write"))
		}
		if !s.completeTicket(t.Context(), ticket, pullResult{ok: true, source: pullerNetwork}) {
			t.Fatal("last ticket did not elect finisher")
		}
		after := s.tickSnapshot()
		wantBytes, wantBlocks := int64(w+17), 2
		if failed {
			wantBytes, wantBlocks = w, 1
		}
		if after.progress.BytesDone != wantBytes || after.progress.PendingBytes != 0 ||
			after.progress.Pulling != 0 || len(after.available) != wantBlocks {
			t.Fatalf("after: %+v available=%v", after.progress, after.available)
		}
		if len(before.available) != 1 || cap(before.available) != 1 {
			t.Fatal("old snapshot mutated")
		}
		if s.completeTicket(t.Context(), ticket, pullResult{ok: true, source: pullerNetwork}) {
			t.Fatal("duplicate ticket elected a second finisher")
		}
		if s.netOwners != 0 || s.netBytes != 0 || len(s.tickets) != 0 {
			t.Fatal("ticket balance leaked")
		}
		s.stopFileContext()
	}
}

func TestNetworkTicketRejectsDescriptorAndForeignOwner(t *testing.T) {
	const w = protocol.MinBlockSize
	file := protocol.FileInfo{
		Size: w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w, Hash: []byte{1}}, {Offset: w, Size: 17, Hash: []byte{2}},
		},
	}
	newState := func() *sharedPullerState {
		s := newSharedPullerState(file, nil, "test", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
		s.startProducer()
		return s
	}
	for _, wrong := range []protocol.BlockInfo{
		{Offset: 1, Size: w, Hash: []byte{1}},
		{Size: w - 1, Hash: []byte{1}},
		{Size: w, Hash: []byte{2}},
	} {
		s := newState()
		if ticket, err := s.reserveTicket(t.Context(), wrong); ticket != nil || err == nil {
			t.Fatal("reserved invalid descriptor")
		}
		if s.acceptCopy(wrong, pullerNativeOther) || len(s.Available()) != 0 || s.Progress().BytesDone != 0 {
			t.Fatal("accepted invalid descriptor")
		}
	}
	s, other := newState(), newState()
	first, err := s.reserveTicket(t.Context(), file.Blocks[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.reserveTicket(t.Context(), file.Blocks[1])
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.reserveTicket(t.Context(), file.Blocks[0])
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := s.reserveTicket(t.Context(), file.Blocks[0]); duplicate != nil || err == nil {
		t.Fatal("reserved same position twice")
	}
	if s.completeTicket(t.Context(), foreign, pullResult{ok: true, source: pullerNetwork}) || s.netOwners != 2 {
		t.Fatal("foreign ticket retired a live owner")
	}
	if s.completeTicket(t.Context(), first, pullResult{}) || s.netOwners != 1 {
		t.Fatal("first failed ticket was not retired")
	}
	if s.completeTicket(t.Context(), first, pullResult{}) || s.netOwners != 1 {
		t.Fatal("duplicate retirement consumed second ticket")
	}
	if s.releaseProducer() || !s.completeTicket(t.Context(), second, pullResult{}) || s.netOwners != 0 || s.netBytes != 0 {
		t.Fatal("last owner was lost")
	}
	other.fail(errors.New("test cleanup"))
	other.releaseProducer()
	other.completeTicket(t.Context(), foreign, pullResult{})
}
