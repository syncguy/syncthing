// Copyright (C) 2026 The Syncthing Authors.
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
	"testing"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestWalkWeakSignaturePolicy(t *testing.T) {
	for _, progress := range []int{-1, 1} {
		for _, compute := range []bool{false, true} {
			t.Run(fmt.Sprintf("progress=%d/compute=%t", progress, compute), func(t *testing.T) {
				ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
				data := bytes.Repeat([]byte("abc"), protocol.MinBlockSize/3+7)
				if err := fs.WriteFile(ffs, "data", data, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := fs.WriteFile(ffs, "empty", nil, 0o600); err != nil {
					t.Fatal(err)
				}
				cfg := Config{
					Folder:                "weak-scan",
					Filesystem:            ffs,
					Hashers:               1,
					ComputeWeak:           compute,
					ProgressTickIntervalS: progress,
					EventLogger:           events.NoopLogger,
				}
				current := make(fakeCurrentFiler)
				for res := range Walk(context.Background(), cfg) {
					if res.Err != nil {
						t.Fatal(res.Err)
					}
					f := res.File
					if f.Name != "data" && f.Name != "empty" {
						continue
					}
					current[f.Name] = f
					if f.Name == "empty" {
						if len(f.Blocks) != 1 || f.Blocks[0].Size != 0 || f.Blocks[0].WeakHash != 0 || f.Blocks[0].WeakHashLocal {
							t.Fatal("empty file must retain its special SHA-only block")
						}
						continue
					}
					var offset int64
					for _, b := range f.Blocks {
						if b.Offset != offset || b.Size <= 0 || b.Offset+int64(b.Size) > int64(len(data)) {
							t.Fatalf("invalid block geometry: %+v", b)
						}
						part := data[b.Offset : b.Offset+int64(b.Size)]
						strong := sha256.Sum256(part)
						if !bytes.Equal(b.Hash, strong[:]) {
							t.Fatal("SHA-256 changed")
						}
						var weak uint32
						if compute {
							weak = adler32.Checksum(part)
						}
						if b.WeakHash != weak || b.WeakHashLocal != compute {
							t.Fatalf("weak=%08x local=%t, want %08x %t", b.WeakHash, b.WeakHashLocal, weak, compute)
						}
						offset += int64(b.Size)
					}
					if offset != int64(len(data)) || len(f.Blocks) < 2 {
						t.Fatal("expected complete file with a short tail")
					}
				}
				if len(current) != 2 {
					t.Fatalf("scanned %d files, want 2", len(current))
				}

				// Enabling collection is not a request to rehash unchanged files.
				cfg.CurrentFiler = current
				cfg.ComputeWeak = true
				for res := range Walk(context.Background(), cfg) {
					if res.Err != nil {
						t.Fatal(res.Err)
					}
					if res.File.Name == "data" || res.File.Name == "empty" {
						t.Fatalf("unchanged file unexpectedly rescanned: %s", res.File.Name)
					}
				}
			})
		}
	}
}
