// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// The same benchmark is built against the pinned pre-optimization source
// and the current source. No image data or network requests are needed.
func BenchmarkRHNativeMiss(b *testing.B) {
	const width = 16 << 20
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("indexed=%t", indexed), func(b *testing.B) {
			_, f := setupSendReceiveFolder(b)
			f.folder.BlockIndexing = indexed
			hash := sha256.Sum256([]byte("no native candidate"))
			block := protocol.BlockInfo{Size: width, Hash: hash[:]}
			file := protocol.FileInfo{
				Name: "native-miss", Size: width, RawBlockSize: width,
				Blocks: []protocol.BlockInfo{block},
			}
			s := newSharedPullerState(file, f.Filesystem(), f.ID, "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
			s.startProducer()
			state := copyBlocksState{sharedPullerState: s, blocks: file.Blocks}
			ctx := b.Context()

			// Both revisions start with the same warm pool. The old code
			// obtains and clears a buffer even when no candidate exists.
			protocol.BufferPool.Put(protocol.BufferPool.Get(width))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if f.copyBlock(ctx, block, state, nil) {
					b.Fatal("unexpected local candidate")
				}
			}
			b.StopTimer()
			if s.failed() != nil || s.Progress().BytesDone != 0 {
				b.Fatal("native miss changed file state")
			}
		})
	}
}

// Only metadata for virtual 16 MiB blocks is allocated. These cases
// measure the actual tick calculation, not sending or writing image data.
func BenchmarkRHProgressTick(b *testing.B) {
	const width = 16 << 20
	const count = 1914
	blocks := make([]protocol.BlockInfo, count)
	reused := make([]int, count/2)
	hash := sha256.Sum256([]byte("virtual block"))
	for i := range blocks {
		blocks[i] = protocol.BlockInfo{Offset: int64(i) * width, Size: width, Hash: hash[:]}
	}
	for i := range reused {
		reused[i] = i
	}

	for _, files := range []int{1, 7, 64} {
		for _, peers := range []int{0, 1, 8} {
			for _, change := range []bool{false, true} {
				name := fmt.Sprintf("files=%d/peers=%d/change=%t", files, peers, change)
				b.Run(name, func(b *testing.B) {
					p := &ProgressEmitter{
						registry:           make(map[string]map[string]*sharedPullerState),
						sentDownloadStates: make(map[protocol.DeviceID]*sentDownloadState),
						connections:        make(map[protocol.DeviceID]protocol.Connection),
						foldersByConns:     make(map[protocol.DeviceID][]string),
						interval:           time.Hour,
						timer:              time.NewTimer(time.Hour),
					}
					defer p.timer.Stop()
					var first *sharedPullerState
					for i := 0; i < files; i++ {
						file := protocol.FileInfo{
							Name: fmt.Sprintf("file-%d", i), Size: int64(count) * width,
							RawBlockSize: width, Blocks: blocks,
						}
						s := newSharedPullerState(file, nil, "folder", "", blocks[len(reused):], reused, false, false, protocol.FileInfo{}, false, false)
						s.attemptID = uint64(i + 1)
						s.startProducer()
						p.Register(s)
						if first == nil {
							first = s
						}
					}
					for i := 0; i < peers; i++ {
						id := protocol.DeviceID{byte(i + 1)}
						p.temporaryIndexSubscribe(newFakeConnection(id, nil), []string{"folder"})
					}
					output, changed, updates := p.tick()
					if !changed || len(output["folder"]) != files || len(updates) != peers {
						b.Fatal("invalid initial snapshot")
					}
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if change {
							first.mut.Lock()
							first.activeRequests ^= 1
							first.mut.Unlock()
						}
						_, changed, updates := p.tick()
						if changed != change || len(updates) != 0 {
							b.Fatal("unexpected snapshot or BEP update")
						}
					}
				})
			}
		}
	}
}
