// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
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
	f.resolveIndexReceipt(protocol.FileInfo{Name: "image"}, receipt, "committed", nil)
	ev, err := sub.Poll(time.Second)
	must(t, err)
	data := ev.Data.(map[string]any)
	if data["attemptID"] != uint64(42) || data["indexStatus"] != "committed" || data["sourcesV1"] != sources {
		t.Fatalf("wrong receipt: %v", data)
	}
}
