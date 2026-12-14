// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
)

func TestValidatePullBlockDescriptors(t *testing.T) {
	hash := sha256.Sum256([]byte("descriptor"))
	empty := sha256.Sum256(nil)
	for _, w := range BlockSizes {
		t.Run(fmt.Sprint(w), func(t *testing.T) {
			file := FileInfo{
				RawBlockSize: int32(w), Size: int64(w) + 17,
				Blocks: []BlockInfo{{Size: w, Hash: hash[:]}, {Offset: int64(w), Size: 17, Hash: hash[:]}},
			}
			if err := ValidatePullBlockDescriptors(file, false); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, tc := range []struct {
		name string
		file FileInfo
		ok   bool
	}{
		{"internal-empty", FileInfo{}, true},
		{"canonical-empty", FileInfo{Blocks: []BlockInfo{{Hash: empty[:]}}}, true},
		{"invalid-empty", FileInfo{Blocks: []BlockInfo{{Hash: hash[:]}}}, false},
		{"missing-empty-digest", FileInfo{Blocks: []BlockInfo{{}}}, false},
		{"legacy-width", FileInfo{Size: 17, Blocks: []BlockInfo{{Size: 17, Hash: hash[:]}}}, true},
		{"short-digest", FileInfo{Size: 1, Blocks: []BlockInfo{{Size: 1, Hash: []byte{1}}}}, false},
		{"oversized-width", FileInfo{RawBlockSize: MaxBlockSize * 2}, false},
		{"nonstandard-width", FileInfo{RawBlockSize: MinBlockSize + 1}, false},
		{"negative-width", FileInfo{RawBlockSize: -1}, false},
		{"too-small-width", FileInfo{RawBlockSize: 1}, false},
		{"missing-blocks", FileInfo{Size: 1}, false},
		{"negative-size", FileInfo{Size: -1}, false},
		{"negative-block", FileInfo{Blocks: []BlockInfo{{Size: -1, Hash: hash[:]}}}, false},
		{"offset-gap", FileInfo{Size: 17, Blocks: []BlockInfo{{Offset: 1, Size: 17, Hash: hash[:]}}}, false},
		{"short-interior", FileInfo{Size: 18, Blocks: []BlockInfo{{Size: 17, Hash: hash[:]}, {Offset: 17, Size: 1, Hash: hash[:]}}}, false},
		{"extra-zero", FileInfo{Size: 1, Blocks: []BlockInfo{{Size: 1, Hash: hash[:]}, {Offset: 1, Hash: empty[:]}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidatePullBlockDescriptors(tc.file, false); (err == nil) != tc.ok {
				t.Fatalf("validation=%v, want success=%t", err, tc.ok)
			}
		})
	}
}

func TestEncryptedPullBlockDescriptors(t *testing.T) {
	if cryptoIsBrokenUnderRaceDetector {
		t.Skip("cannot test")
	}
	hash := sha256.Sum256([]byte("descriptor"))
	empty := sha256.Sum256(nil)
	var key [keySize]byte
	for _, width := range []int{MinBlockSize, MaxBlockSize} {
		plain := FileInfo{
			Name: "image", RawBlockSize: int32(width), Size: int64(width) + 17,
			Blocks: []BlockInfo{{Size: width, Hash: hash[:]}, {Offset: int64(width), Size: 17, Hash: hash[:]}},
		}
		enc := encryptFileInfo(testKeyGen, plain, &key)
		if err := ValidatePullBlockDescriptors(enc, true); err != nil {
			t.Fatal(err)
		}
		if err := ValidatePullBlockDescriptors(enc, false); err == nil {
			t.Fatal("encrypted geometry accepted as plain")
		}
		if enc.Blocks[1].Size != minPaddedSize+blockOverhead {
			t.Fatal("test must exercise encrypted padding")
		}
		wrong := enc
		wrong.RawBlockSize--
		if err := ValidatePullBlockDescriptors(wrong, true); err == nil {
			t.Fatal("invalid encrypted width accepted")
		}
		wrong = enc
		wrong.Blocks = slices.Clone(enc.Blocks)
		wrong.Blocks[1].Hash = hash[:]
		if err := ValidatePullBlockDescriptors(wrong, true); err == nil {
			t.Fatal("plain hash accepted as encrypted token")
		}
		wrong.Blocks[1] = enc.Blocks[1]
		wrong.Blocks[1].Size--
		wrong.Size--
		if err := ValidatePullBlockDescriptors(wrong, true); err == nil {
			t.Fatal("undersized encrypted tail accepted")
		}
	}
	enc := encryptFileInfo(testKeyGen, FileInfo{Name: "empty", Blocks: []BlockInfo{{Hash: empty[:]}}}, &key)
	if err := ValidatePullBlockDescriptors(enc, true); err != nil {
		t.Fatal("encrypted empty file:", err)
	}
}
