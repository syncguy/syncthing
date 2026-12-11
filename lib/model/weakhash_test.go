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

	"github.com/syncthing/syncthing/lib/protocol"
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
	state := &sharedPullerState{
		file: file, collectWeak: true, pullNeeded: count,
		weakHashes: make([]uint32, count), weakComputed: make([]bool, count),
	}
	var wg sync.WaitGroup
	for i, block := range file.Blocks {
		wg.Go(func() {
			if i == 0 {
				state.rememberWeakZero(block)
			} else {
				state.rememberWeak(block, buffers[i])
			}
			state.pullDone(block)
		})
	}
	// Take snapshots concurrently with updates to catch unsafe mutation.
	for range count {
		_ = state.finishedFile()
	}
	wg.Wait()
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
