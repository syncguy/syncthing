// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

func TestIndexReceiptRenamePair(t *testing.T) {
	for _, tc := range []struct {
		first, second, result string
		want                  int
	}{
		{"committed", "committed", "committed", 3},
		{"committed", "committed_notify_failed", "committed_notify_failed", 3},
		{"committed", "index_skipped", "partial_commit", 0},
		{"commit_unconfirmed", "committed", "partial_commit", 0},
		{"commit_unconfirmed", "index_skipped", "commit_unconfirmed", 0},
	} {
		t.Run(tc.first+"/"+tc.second, func(t *testing.T) {
			m, f := setupSendReceiveFolder(t)
			sub := m.evLogger.Subscribe(events.ItemIndexResult)
			defer sub.Unsubscribe()
			pair := &renameIndexReceipt{attemptID: 123, source: "old", target: "new", blocks: 3, bytes: 17, outcomes: make(map[string]string)}
			receipt := &fileIndexReceipt{rename: pair}
			read := func() int {
				blockStatsMut.Lock()
				defer blockStatsMut.Unlock()
				return blockStats["renamed"]
			}
			before := read()
			f.resolveIndexReceipt(protocol.FileInfo{Name: "new"}, receipt, tc.first, nil)
			if read() != before {
				t.Fatal("rename counted before both jobs resolved")
			}
			f.resolveIndexReceipt(protocol.FileInfo{Name: "old"}, receipt, tc.second, nil)
			f.resolveIndexReceipt(protocol.FileInfo{Name: "old"}, receipt, tc.second, nil)
			if read()-before != tc.want {
				t.Fatalf("rename tally delta %d, want %d", read()-before, tc.want)
			}
			ev, err := sub.Poll(time.Second)
			must(t, err)
			if ev.Data.(map[string]any)["indexStatus"] != tc.result {
				t.Fatalf("wrong result: %v", ev.Data)
			}
		})
	}
}

func TestIndexReceiptSources(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	sub := m.evLogger.Subscribe(events.ItemIndexResult)
	defer sub.Unsubscribe()
	sources := PullerSourcesV1{Temp: PullerSource{Blocks: 1, Bytes: 131072}, Zero: PullerSource{Blocks: 1, Bytes: 17}}
	receipt := &fileIndexReceipt{attemptID: 42, installed: time.Now(), reused: 1, copied: 1, origin: 1, minBlocks: 1, sources: sources}
	blockStatsMut.Lock()
	before := blockStats["reused"]
	blockStatsMut.Unlock()
	f.resolveIndexReceipt(protocol.FileInfo{Name: "image"}, receipt, "committed", nil)
	f.resolveIndexReceipt(protocol.FileInfo{Name: "image"}, receipt, "committed", nil)
	blockStatsMut.Lock()
	delta := blockStats["reused"] - before
	blockStatsMut.Unlock()
	if delta != 1 {
		t.Fatalf("duplicate receipt accounted more than once: %d", delta)
	}
	ev, err := sub.Poll(time.Second)
	must(t, err)
	data := ev.Data.(map[string]any)
	if data["attemptID"] != uint64(42) || data["indexStatus"] != "committed" || data["sourcesV1"] != sources {
		t.Fatalf("wrong receipt: %v", data)
	}
}

type receiptFinishBarrierLogger struct {
	events.Logger
	beforeFinish func()
}

func (l receiptFinishBarrierLogger) Log(kind events.EventType, data any) {
	if kind == events.ItemFinished {
		l.beforeFinish()
	}
	l.Logger.Log(kind, data)
}

func TestIndexReceiptReusedAndZeroThroughCommit(t *testing.T) {
	const width = protocol.MinBlockSize
	for _, disabled := range []bool{false, true} {
		for _, fast := range []bool{false, true} {
			t.Run(fmt.Sprintf("disabled=%t/terminal-first=%t", disabled, fast), func(t *testing.T) {
				m, f := setupSendReceiveFolder(t)
				t.Cleanup(m.evCancel)
				f.DisableSparseFiles = true
				f.DisableFsync = true
				f.WeakHashMinSizeMiB = 0
				emitter := f.model.progressEmitter
				emitter.mut.Lock()
				emitter.disabled = disabled
				emitter.mut.Unlock()
				sub := m.evLogger.Subscribe(events.ItemStarted | events.ItemFinished | events.ItemIndexResult)
				defer sub.Unsubscribe()
				payload := append(make([]byte, width), bytes.Repeat([]byte{0xff}, width)...)
				blocks, err := scanner.Blocks(t.Context(), bytes.NewReader(payload), width, int64(len(payload)), nil)
				must(t, err)
				file := protocol.FileInfo{Name: "image", Size: int64(len(payload)), RawBlockSize: width, Blocks: blocks, Permissions: 0o644, Version: protocol.Vector{}.Update(device1.Short())}
				writeFile(t, f.mtimefs, fs.TempName(file.Name), bytes.Repeat([]byte{0xff}, 2*width))
				copies := make(chan copyBlocksState, 1)
				pulls := make(chan pullBlockState, 2)
				finish := make(chan *sharedPullerState, 1)
				jobs := make(chan dbUpdateJob, 1)
				scans := make(chan string, 2)
				must(t, f.handleFile(t.Context(), file, copies))
				close(copies)
				f.copierRoutine(t.Context(), copies, pulls, finish)
				close(pulls)
				f.pullerRoutine(t.Context(), pulls, finish)
				close(finish)
				commit := func() {
					close(jobs)
					count, err := f.dbUpdaterRoutine(jobs, scans, func() {})
					must(t, err)
					if count != 1 {
						t.Fatalf("committed=%d", count)
					}
				}
				if fast {
					f.evLogger = receiptFinishBarrierLogger{Logger: f.evLogger, beforeFinish: commit}
				}
				f.finisherRoutine(t.Context(), finish, jobs, scans)
				if emitter.BytesCompleted(f.folderID) != 0 {
					t.Fatal("temporary progress survived index job publication")
				}
				if !fast {
					commit()
				}
				var attemptID uint64
				kinds := []events.EventType{events.ItemStarted, events.ItemFinished, events.ItemIndexResult}
				if fast {
					kinds[1], kinds[2] = kinds[2], kinds[1]
				}
				for _, kind := range kinds {
					ev, err := sub.Poll(time.Second)
					must(t, err)
					if ev.Type != kind {
						t.Fatalf("event %v want %v", ev.Type, kind)
					}
					data := ev.Data.(map[string]any)
					if kind == events.ItemStarted {
						attemptID = data["attemptID"].(uint64)
					}
					if attemptID == 0 || data["attemptID"] != attemptID || data["attemptEpoch"] != fileIndexAttemptEpoch {
						t.Fatalf("uncorrelated event: %v", data)
					}
					if kind == events.ItemFinished && data["indexStatus"] != "pending" {
						t.Fatalf("wrong pending receipt: %v", data)
					}
					if kind == events.ItemIndexResult {
						sources := data["sourcesV1"].(PullerSourcesV1)
						want := PullerSourcesV1{Temp: PullerSource{Blocks: 1, Bytes: width}, Zero: PullerSource{Blocks: 1, Bytes: width}}
						if data["indexStatus"] != "committed" || sources != want {
							t.Fatalf("wrong receipt: %v", data)
						}
					}
				}
				local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
				must(t, err)
				if !ok || !local.Version.Equal(file.Version) {
					t.Fatal("installed generation missing")
				}
			})
		}
	}
}
