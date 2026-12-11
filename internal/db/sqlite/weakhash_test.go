// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"testing"

	"github.com/syncthing/syncthing/internal/gen/bep"
	"github.com/syncthing/syncthing/internal/gen/dbproto"
	"github.com/syncthing/syncthing/lib/protocol"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestWeakHashMergeGeometryAndUnknownFields(t *testing.T) {
	old := &dbproto.BlockList{Blocks: []*bep.BlockInfo{
		{Hash: []byte{1}, Size: 42},
		{Hash: []byte{2}, Size: 23, WeakHash: 17},
	}}
	unknown := protowire.AppendTag(nil, 100, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, 123)
	old.Blocks[0].ProtoReflect().SetUnknown(unknown)
	incoming := []protocol.BlockInfo{
		{Hash: []byte{1}, Size: 42, WeakHash: 12},
		{Hash: []byte{2}, Offset: 42, Size: 23, WeakHash: 99, WeakHashLocal: true},
	}
	if !mergeWeakHashes(old, incoming, false) || old.Blocks[0].WeakHash != 12 || old.Blocks[1].WeakHash != 17 {
		t.Fatal("remote conflict overwrote existing hint or empty hint was not filled")
	}
	if !mergeWeakHashes(old, incoming, true) || old.Blocks[1].WeakHash != 99 {
		t.Fatal("verified local value did not replace hint")
	}
	if !bytes.Equal(old.Blocks[0].ProtoReflect().GetUnknown(), unknown) {
		t.Fatal("unknown protobuf field lost")
	}
	if mergeWeakHashes(old, incoming, true) {
		t.Fatal("identical list must be idempotent")
	}
	for _, mutate := range []func([]protocol.BlockInfo){
		func(b []protocol.BlockInfo) { b[1].Size++ },
		func(b []protocol.BlockInfo) { b[1].Offset++ },
		func(b []protocol.BlockInfo) { b[1].Hash = []byte{3} },
	} {
		other := append([]protocol.BlockInfo(nil), incoming...)
		other[0].WeakHash = 77
		other[0].WeakHashLocal = true
		mutate(other)
		before := proto.Clone(old)
		if mergeWeakHashes(old, other, true) || !proto.Equal(old, before) {
			t.Fatal("incompatible geometry mutated block list")
		}
	}
}
