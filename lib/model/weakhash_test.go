// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"crypto/sha256"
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
	state.rememberWeak(block, []byte{1})
	state.rememberWeakZero(block)
	got := state.finishedFile().Blocks[0]
	if got.WeakHashLocal || got.WeakHash != 42 {
		t.Fatal("disabled collection changed metadata")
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
