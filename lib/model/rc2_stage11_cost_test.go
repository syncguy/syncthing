// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// Identical harness on pre-M3 and candidate. A sample measures the production
// tickLocked body with the registry mutex held, excluding pre-tick setup,
// lock acquisition and network publication. No competing mutex owner.
func BenchmarkRC2Stage11ProgressCost(b *testing.B) {
	const width = 16 << 20
	const count = 1914
	hash := sha256.Sum256([]byte("virtual block"))
	blocks := make([]protocol.BlockInfo, count)
	reused := make([]int, count/2)
	for i := range blocks {
		blocks[i] = protocol.BlockInfo{Offset: int64(i) * width, Size: width, Hash: hash[:]}
	}
	for i := range reused {
		reused[i] = i
	}
	folders := []string{"folder", "empty-1", "empty-2", "empty-3", "empty-4", "empty-5", "empty-6", "empty-7"}
	for _, files := range []int{0, 1, 7, 64} {
		for _, peers := range []int{0, 1, 8} {
			for _, mode := range []string{"unchanged", "changed", "reconnect"} {
				if (files == 0 && mode == "changed") || (peers == 0 && mode == "reconnect") {
					continue
				}
				b.Run(fmt.Sprintf("files=%d/peers=%d/%s", files, peers, mode), func(b *testing.B) {
					p := &ProgressEmitter{
						registry:           make(map[string]map[string]*sharedPullerState),
						sentDownloadStates: make(map[protocol.DeviceID]*sentDownloadState),
						connections:        make(map[protocol.DeviceID]protocol.Connection),
						foldersByConns:     make(map[protocol.DeviceID][]string),
						resetPeers:         make(map[protocol.DeviceID]bool),
						pendingForgets:     make(map[protocol.DeviceID]map[string][]protocol.FileDownloadProgressUpdate),
						wake:               make(chan struct{}, 1),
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
					conns := make([][2]protocol.Connection, peers)
					for i := range conns {
						id := protocol.DeviceID{byte(i + 1)}
						conns[i] = [2]protocol.Connection{newFakeConnection(id, nil), newFakeConnection(id, nil)}
						p.temporaryIndexSubscribe(conns[i][0], folders)
					}
					output, changed, updates := p.tick()
					if changed != (files > 0) || len(output["folder"]) != files || (files > 0 && len(updates) != peers) {
						b.Fatal("wrong warm-up snapshot")
					}
					samples := make([]int64, b.N)
					var sum int64
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						b.StopTimer()
						if mode == "changed" {
							first.mut.Lock()
							first.activeRequests ^= 1
							first.mut.Unlock()
						}
						if mode == "reconnect" {
							for j := range conns {
								p.temporaryIndexSubscribe(conns[j][(i+1)%2], folders)
							}
						}
						b.StartTimer()
						p.mut.Lock()
						start := time.Now()
						out, changed, updates := p.tickLocked()
						elapsed := time.Since(start).Nanoseconds()
						p.mut.Unlock()
						samples[i] = elapsed
						sum += elapsed
						b.StopTimer()
						if changed != (mode == "changed") || len(out["folder"]) != files {
							b.Fatal("wrong snapshot or changed flag")
						}
						if mode != "reconnect" || files == 0 {
							if len(updates) != 0 {
								b.Fatal("unexpected updates")
							}
						} else {
							forgets, appends := 0, 0
							for _, u := range updates {
								for _, entry := range u.updates {
									switch entry.UpdateType {
									case protocol.FileDownloadProgressUpdateTypeForget:
										forgets++
									case protocol.FileDownloadProgressUpdateTypeAppend:
										appends++
									}
								}
							}
							if forgets != files*peers || appends != files*peers {
								b.Fatalf("reconnect replay forget=%d append=%d want=%d", forgets, appends, files*peers)
							}
						}
						b.StartTimer()
					}
					b.StopTimer()
					slices.Sort(samples)
					b.ReportMetric(float64(sum)/float64(b.N), "mean-mutex-ns")
					b.ReportMetric(float64(samples[(95*b.N+99)/100-1]), "p95-mutex-ns")
				})
			}
		}
	}
}
