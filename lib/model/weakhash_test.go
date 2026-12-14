// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"hash/adler32"
	"sync"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

func TestWeakHashPullerStateConcurrent(t *testing.T) {
	const count = 16
	const blockSize = protocol.MinBlockSize
	file := protocol.FileInfo{RawBlockSize: blockSize, Size: count * blockSize}
	buffers := make([][]byte, count)
	for i := range buffers {
		buffers[i] = bytes.Repeat([]byte{byte(i)}, blockSize)
		hash := sha256.Sum256(buffers[i])
		file.Blocks = append(file.Blocks, protocol.BlockInfo{
			Hash: hash[:], Offset: int64(i * blockSize), Size: blockSize,
		})
		if i%2 == 1 {
			file.Blocks[i].WeakHash = 42
		}
	}
	state := newSharedPullerState(file, nil, "test", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	state.collectWeak = true
	state.weakHashes = make([]uint32, count)
	state.weakComputed = make([]bool, count)
	state.startProducer()
	var wg sync.WaitGroup
	for i, block := range file.Blocks {
		ticket, err := state.reserveTicket(t.Context(), block)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			if !state.beginTicket(ticket) {
				t.Error("ticket not admitted")
				return
			}
			result := state.verifiedPullResult(block, buffers[i])
			if i == 0 {
				result = state.zeroPullResult(block)
			}
			if state.completeTicket(t.Context(), ticket, result) {
				t.Error("finisher elected while producer is alive")
			}
		})
	}
	// Take snapshots concurrently with updates to catch unsafe mutation.
	for range count {
		_ = state.finishedFile()
	}
	wg.Wait()
	if !state.releaseProducer() || state.failed() != nil || state.netOwners != 0 || state.netBytes != 0 {
		t.Fatal("ticket balance or final owner failure:", state.failed())
	}
	got := state.finishedFile()
	if state.pullNeeded != 0 {
		t.Fatal("pending pulls remain")
	}
	for i, block := range got.Blocks {
		if i%2 == 1 {
			if block.WeakHashLocal || block.WeakHash != 42 {
				t.Fatalf("block %d: received signature changed", i)
			}
		} else if !block.WeakHashLocal || block.WeakHash != adler32.Checksum(buffers[i]) {
			t.Fatalf("block %d: incorrect computed Adler-32", i)
		}
		if file.Blocks[i].WeakHashLocal || file.Blocks[i].WeakHash != uint32(i%2)*42 {
			t.Fatalf("block %d: immutable input modified", i)
		}
	}
}

func TestWeakHashPullerStateDisabled(t *testing.T) {
	block := protocol.BlockInfo{Size: 1, WeakHash: 42}
	state := &sharedPullerState{file: protocol.FileInfo{Blocks: []protocol.BlockInfo{block}}}
	if state.verifiedBlockResult(block, []byte{1}, pullerNativeOther).weakComputed ||
		state.zeroPullResult(block).weakComputed {
		t.Fatal("disabled collection computed signature")
	}
	got := state.finishedFile().Blocks[0]
	if got.WeakHashLocal || got.WeakHash != 42 {
		t.Fatal("disabled collection changed metadata")
	}
}

// Exercise the real native write, then inject a neighboring failure at
// the exact boundary before acceptance. No signature or position may leak.
func TestWeakHashLocalAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name    string
		collect bool
		hint    uint32
		fail    bool
	}{
		{"success", true, 0, false},
		{"failure-after-write", true, 0, true},
		{"existing-hint", true, 42, false},
		{"disabled", false, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			payload := []byte("verified local data")
			hash := sha256.Sum256(payload)
			block := protocol.BlockInfo{Size: len(payload), Hash: hash[:], WeakHash: tc.hint}
			file := protocol.FileInfo{Name: "target", Size: int64(len(payload)), Blocks: []protocol.BlockInfo{block}}
			s := newSharedPullerState(file, f.Filesystem(), f.ID, fs.TempName(file.Name), file.Blocks, nil, true, false, protocol.FileInfo{}, false, false)
			s.collectWeak = tc.collect
			if tc.collect {
				s.weakHashes = make([]uint32, 1)
				s.weakComputed = make([]bool, 1)
			}
			s.startProducer()
			defer cleanupSharedPullerState(s)
			state := copyBlocksState{sharedPullerState: s, blocks: file.Blocks}
			writeFile(t, f.Filesystem(), "source", payload)
			result := f.copyBlockFromFile(t.Context(), "source", 0, state, f.Filesystem(), block, func() []byte {
				return make([]byte, len(payload))
			})
			wantComputed := tc.collect && tc.hint == 0
			if !result.ok || result.weakComputed != wantComputed || (wantComputed && result.weak != adler32.Checksum(payload)) {
				t.Fatalf("unexpected write result: %+v", result)
			}
			if got := s.finishedFile().Blocks[0]; got.WeakHashLocal || got.WeakHash != tc.hint || len(s.Available()) != 0 {
				t.Fatal("write published metadata before acceptance")
			}
			if tc.fail {
				s.fail(errors.New("neighbor failed after local write"))
			}
			if accepted := s.acceptCopyResult(block, result); accepted == tc.fail {
				t.Fatalf("accepted=%t fail=%t", accepted, tc.fail)
			}
			got := s.finishedFile().Blocks[0]
			if tc.fail {
				if got.WeakHashLocal || got.WeakHash != tc.hint || len(s.Available()) != 0 || s.Progress().BytesDone != 0 || s.sources.NativeOther.Blocks != 0 {
					t.Fatal("failed local write published progress or signature")
				}
			} else {
				if got.WeakHashLocal != wantComputed || (wantComputed && got.WeakHash != result.weak) || (!wantComputed && got.WeakHash != tc.hint) ||
					len(s.Available()) != 1 || s.Progress().BytesDone != file.Size {
					t.Fatal("successful acceptance did not publish exact metadata")
				}
			}
		})
	}
}

func TestWeakHashLocalZeroAcceptance(t *testing.T) {
	const w = protocol.MinBlockSize
	hash := sha256.Sum256(make([]byte, w))
	block := protocol.BlockInfo{Size: w, Hash: hash[:]}
	file := protocol.FileInfo{Size: w, Blocks: []protocol.BlockInfo{block}}
	for _, fail := range []bool{false, true} {
		s := newSharedPullerState(file, nil, "test", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
		s.collectWeak = true
		s.weakHashes = make([]uint32, 1)
		s.weakComputed = make([]bool, 1)
		s.startProducer()
		result := s.zeroPullResult(block)
		if !result.weakComputed || result.weak != adler32.Checksum(make([]byte, w)) || s.weakComputed[0] {
			t.Fatal("zero result is not deferred")
		}
		if fail {
			s.fail(errors.New("injected failure"))
		}
		if accepted := s.acceptCopyResult(block, result); accepted == fail || s.weakComputed[0] == fail {
			t.Fatal("zero acceptance and signature diverged")
		}
	}
}

func TestWeakHintsInherited(t *testing.T) {
	const w = protocol.MinBlockSize
	src := protocol.FileInfo{
		Size: w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w, Hash: []byte{1}, WeakHash: 42, WeakHashLocal: true},
			{Offset: w, Size: 17, Hash: []byte{2}, WeakHash: 43},
		},
	}
	dst := src
	dst.Blocks = []protocol.BlockInfo{
		{Size: w, Hash: []byte{1}},
		{Offset: w, Size: 17, Hash: []byte{2}, WeakHash: 99},
	}
	got := inheritWeakHints(dst, src)
	if got.Blocks[0].WeakHash != 42 || got.Blocks[0].WeakHashLocal || got.Blocks[1].WeakHash != 99 || dst.Blocks[0].WeakHash != 0 {
		t.Fatal("Hint inheritance changed provenance or input")
	}
	dst.Blocks[1].Size--
	if got := inheritWeakHints(dst, src); got.Blocks[0].WeakHash != 0 {
		t.Fatal("Inherited from different geometry")
	}
	dst.Blocks[1].Size++
	src.Encrypted = []byte{1}
	if got := inheritWeakHints(dst, src); got.Blocks[0].WeakHash != 0 {
		t.Fatal("Inherited encrypted hint")
	}
}

func TestWeakHashTempReuseWhileSearchOff(t *testing.T) {
	_, f := setupSendReceiveFolder(t)
	f.WeakHashMinSizeMiB = 0
	payload := bytes.Repeat([]byte{7}, protocol.MinBlockSize+17)
	blocks, err := scanner.Blocks(t.Context(), bytes.NewReader(payload), protocol.MinBlockSize, int64(len(payload)), nil)
	if err != nil {
		t.Fatal(err)
	}
	file := protocol.FileInfo{Name: "image", Size: int64(len(payload)), Blocks: blocks}
	temp := fs.TempName(file.Name)
	writeFile(t, f.Filesystem(), temp, payload)
	in := make(chan copyBlocksState, 1)
	if err := f.handleFile(t.Context(), file, in); err != nil {
		t.Fatal(err)
	}
	state := <-in
	defer state.stopFileContext()
	if f.WeakHashEnabled(file.Size) || len(state.blocks) != 0 || state.reused != len(blocks) {
		t.Fatal("Unexpected search or missing reused positions")
	}
	for i, b := range state.file.Blocks {
		want := adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
		if b.WeakHash != want || !b.WeakHashLocal || file.Blocks[i].WeakHash != 0 {
			t.Fatalf("Incorrect temp hint at %d", i)
		}
	}
	if !state.releaseProducer() {
		t.Fatal("Expected finisher")
	}
	if ok, err := state.finalClose(); !ok || err != nil {
		t.Fatalf("close=%t err=%v", ok, err)
	}
}
