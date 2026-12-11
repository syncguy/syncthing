// Copyright (C) 2025 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"

	"github.com/jmoiron/sqlx"
	"github.com/syncthing/syncthing/internal/gen/dbproto"
	"github.com/syncthing/syncthing/lib/protocol"
	"google.golang.org/protobuf/proto"
)

func hasWeakHashes(blocks []protocol.BlockInfo) bool {
	for _, b := range blocks {
		if b.WeakHash != 0 || b.WeakHashLocal {
			return true
		}
	}
	return false
}

// Merge only weak metadata. Do not replace the existing strong block list or
// unknown protobuf fields. Offsets on the wire may be omitted; ordered sizes
// define the same geometry, regardless of the serialized offsets.
func mergeBlockListWeakHashes(tx *sqlx.Tx, key []byte, incoming []protocol.BlockInfo, local bool) error {
	var raw []byte
	if err := tx.Get(&raw, "SELECT blprotobuf FROM blocklists WHERE blocklist_hash = ?", key); err != nil {
		return err
	}
	var old dbproto.BlockList
	if err := proto.Unmarshal(raw, &old); err != nil {
		return err
	}
	if !mergeWeakHashes(&old, incoming, local) {
		return nil
	}
	merged, err := proto.Marshal(&old)
	if err != nil {
		return err
	}
	_, err = tx.Exec("UPDATE blocklists SET blprotobuf = ? WHERE blocklist_hash = ?", merged, key)
	return err
}

func mergeWeakHashes(old *dbproto.BlockList, incoming []protocol.BlockInfo, local bool) bool {
	if len(old.Blocks) != len(incoming) {
		return false
	}
	var offset int64
	for i, b := range incoming {
		prev := old.Blocks[i]
		if prev == nil || b.Size < 0 || int64(prev.Size) != int64(b.Size) || !bytes.Equal(prev.Hash, b.Hash) {
			return false
		}
		if (prev.Offset != 0 && prev.Offset != offset) || (b.Offset != 0 && b.Offset != offset) {
			return false
		}
		offset += int64(b.Size)
	}
	changed := false
	for i, b := range incoming {
		prev := old.Blocks[i]
		if local && b.WeakHashLocal || prev.WeakHash == 0 && b.WeakHash != 0 {
			if prev.WeakHash != b.WeakHash {
				prev.WeakHash = b.WeakHash
				changed = true
			}
		}
	}
	return changed
}
