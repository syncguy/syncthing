// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package scanner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"hash/adler32"
	mrand "math/rand"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"
)

var blocksTestData = []struct {
	data      []byte
	blocksize int
	hash      []string
}{
	{
		[]byte(""), 1024,
		[]string{
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
	},
	{
		[]byte("contents"), 1024,
		[]string{
			"d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8",
		},
	},
	{
		[]byte("contents"), 9,
		[]string{
			"d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8",
		},
	},
	{
		[]byte("contents"), 8,
		[]string{
			"d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8",
		},
	},
	{
		[]byte("contents"), 7,
		[]string{
			"ed7002b439e9ac845f22357d822bac1444730fbdb6016d3ec9432297b9ec9f73",
			"043a718774c572bd8a25adbeb1bfcd5c0256ae11cecf9f9c3f925d0e52beaf89",
		},
	},
	{
		[]byte("contents"), 3,
		[]string{
			"1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
			"e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
			"44ad63f60af0f6db6fdde6d5186ef78176367df261fa06be3079b6c80c8adba4",
		},
	},
	{
		[]byte("conconts"), 3,
		[]string{
			"1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
			"1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
			"44ad63f60af0f6db6fdde6d5186ef78176367df261fa06be3079b6c80c8adba4",
		},
	},
	{
		[]byte("contenten"), 3,
		[]string{
			"1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
			"e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
			"e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
		},
	},
}

func TestBlocks(t *testing.T) {
	for testNo, test := range blocksTestData {
		buf := bytes.NewBuffer(test.data)
		blocks, err := Blocks(context.TODO(), buf, test.blocksize, -1, nil)
		if err != nil {
			t.Fatal(err)
		}

		if l := len(blocks); l != len(test.hash) {
			t.Fatalf("%d: Incorrect number of blocks %d != %d", testNo, l, len(test.hash))
		} else {
			i := 0
			for off := int64(0); off < int64(len(test.data)); off += int64(test.blocksize) {
				if blocks[i].Offset != off {
					t.Errorf("%d/%d: Incorrect offset %d != %d", testNo, i, blocks[i].Offset, off)
				}

				bs := test.blocksize
				if rem := len(test.data) - int(off); bs > rem {
					bs = rem
				}
				if int(blocks[i].Size) != bs {
					t.Errorf("%d/%d: Incorrect length %d != %d", testNo, i, blocks[i].Size, bs)
				}
				if h := fmt.Sprintf("%x", blocks[i].Hash); h != test.hash[i] {
					t.Errorf("%d/%d: Incorrect block hash %q != %q", testNo, i, h, test.hash[i])
				}

				i++
			}
		}
	}
}

func BenchmarkValidate(b *testing.B) {
	type block struct {
		data []byte
		hash [protocol.BlockHashSize]byte
	}
	var blocks []block
	const blocksPerType = 100

	r := mrand.New(mrand.NewSource(0x136bea689e851))

	// Valid blocks.
	for range blocksPerType {
		var b block
		b.data = make([]byte, 128<<10)
		r.Read(b.data)
		b.hash = sha256.Sum256(b.data)
		blocks = append(blocks, b)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for _, b := range blocks {
			Validate(b.data, b.hash[:])
		}
	}
}

func TestBlocksWithWeakHash(t *testing.T) {
	for _, test := range blocksTestData {
		strong, err := Blocks(context.Background(), bytes.NewReader(test.data), test.blocksize, int64(len(test.data)), nil)
		if err != nil {
			t.Fatal(err)
		}
		both, err := blocksWithWeakHash(context.Background(), bytes.NewReader(test.data), test.blocksize, int64(len(test.data)), nil, true)
		if err != nil || len(strong) != len(both) {
			t.Fatalf("block lists: %v", err)
		}
		for i, b := range both {
			if !bytes.Equal(b.Hash, strong[i].Hash) || b.Offset != strong[i].Offset || b.Size != strong[i].Size || strong[i].WeakHash != 0 || strong[i].WeakHashLocal {
				t.Fatalf("strong block identity changed: %v", b)
			}
			if b.Size > 0 {
				want := adler32.Checksum(test.data[b.Offset : b.Offset+int64(b.Size)])
				if !b.WeakHashLocal || b.WeakHash != want {
					t.Fatalf("weak hash: got %x, want %x", b.WeakHash, want)
				}
			} else if b.WeakHash != 0 || b.WeakHashLocal {
				t.Fatal("empty file has a weak hash")
			}
		}
	}
}

func TestBlocksWithMissingWeakHash(t *testing.T) {
	data := []byte("abcdefghij")
	got, err := blocksWithWeakHashSelection(t.Context(), bytes.NewReader(data), 3, int64(len(data)), nil, func(i int) bool { return i%2 == 0 })
	if err != nil || len(got) != 4 {
		t.Fatalf("blocks: %v", err)
	}
	for i, b := range got {
		if i%2 == 0 {
			if !b.WeakHashLocal || b.WeakHash != adler32.Checksum(data[b.Offset:b.Offset+int64(b.Size)]) {
				t.Fatalf("block %d: missing signature", i)
			}
		} else if b.WeakHash != 0 || b.WeakHashLocal {
			t.Fatalf("block %d: unnecessary signature", i)
		}
	}
}
