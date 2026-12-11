// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/syncthing/syncthing/internal/gen/bep"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestWeakHashHistoricalWire(t *testing.T) {
	for _, value := range []uint32{0, 1, 0xffffffff} {
		raw := protowire.AppendTag(nil, 4, protowire.VarintType)
		raw = protowire.AppendVarint(raw, uint64(value))
		var block bep.BlockInfo
		if err := proto.Unmarshal(raw, &block); err != nil {
			t.Fatal(err)
		}
		got := BlockInfoFromWire(&block)
		if got.WeakHash != value || got.WeakHashLocal {
			t.Fatalf("historical tag 4: got %v", got)
		}
		got.WeakHashLocal = true
		if BlockInfoFromWire(got.ToWire()).WeakHashLocal {
			t.Fatal("local provenance serialized")
		}
	}
}

func TestWeakHashIndexRoundTrip(t *testing.T) {
	hash := sha256.Sum256([]byte("payload"))
	blocks := []BlockInfo{
		{Hash: hash[:], Size: MinBlockSize, WeakHash: 0xffffffff, WeakHashLocal: true},
		{Hash: hash[:], Offset: MinBlockSize, Size: MinBlockSize},
	}
	file := FileInfo{Name: "test", RawBlockSize: MinBlockSize, Size: 2 * MinBlockSize, Blocks: blocks}
	check := func(got FileInfo) {
		t.Helper()
		if len(got.Blocks) != 2 || got.Blocks[0].WeakHash != 0xffffffff || got.Blocks[1].WeakHash != 0 || got.Blocks[0].WeakHashLocal {
			t.Fatal("mixed signatures lost or provenance leaked")
		}
		if !bytes.Equal(BlocksHash(got.Blocks), BlocksHash(blocks)) {
			t.Fatal("strong identity changed")
		}
	}
	idx := Index{Folder: "test", Files: []FileInfo{file}}
	raw, err := proto.Marshal(idx.toWire())
	if err != nil {
		t.Fatal(err)
	}
	var wi bep.Index
	if err := proto.Unmarshal(raw, &wi); err != nil {
		t.Fatal(err)
	}
	check(indexFromWire(&wi).Files[0])
	up := IndexUpdate{Folder: "test", Files: []FileInfo{file}}
	raw, err = proto.Marshal(up.toWire())
	if err != nil {
		t.Fatal(err)
	}
	var wu bep.IndexUpdate
	if err := proto.Unmarshal(raw, &wu); err != nil {
		t.Fatal(err)
	}
	check(indexUpdateFromWire(&wu).Files[0])
}
