// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"hash/adler32"
	"math/rand"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

func TestRollingFinderCopier(t *testing.T) {
	const size = protocol.MinBlockSize
	for _, tc := range []struct {
		name      string
		threshold int64
		busy      bool
		mixed     bool
		shifted   int
	}{
		{name: "enabled", threshold: 1, shifted: 8},
		{name: "disabled"},
		{name: "below_threshold", threshold: 2},
		{name: "busy", threshold: 1, busy: true},
		{name: "mixed_and_false_hint", threshold: 1, mixed: true, shifted: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := make([]byte, 8*size+17)
			rand.New(rand.NewSource(42)).Read(payload)
			oldData := append([]byte("shift"), payload...)
			oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), size, int64(len(oldData)), nil)
			if err != nil {
				t.Fatal(err)
			}
			old := protocol.FileInfo{Name: "rolling.bin", Size: int64(len(oldData)), RawBlockSize: size, Blocks: oldBlocks}
			old.BlocksHash = protocol.BlocksHash(old.Blocks)
			_, f := setupSendReceiveFolder(t, old)
			f.WeakHashMinSizeMiB = tc.threshold
			writeFile(t, f.Filesystem(), old.Name, oldData)

			target := old
			target.Size = int64(len(payload))
			target.Blocks, err = scanner.Blocks(t.Context(), bytes.NewReader(payload), size, target.Size, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i := range target.Blocks {
				b := &target.Blocks[i]
				b.WeakHash = adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
			}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			if tc.mixed {
				target.Blocks[0].WeakHash = 0
				target.Blocks[1].WeakHash = target.Blocks[2].WeakHash
			}

			if tc.busy {
				rollingSearchSlot <- struct{}{}
				defer func() { <-rollingSearchSlot }()
			}
			in := make(chan copyBlocksState, 1)
			pulls := make(chan pullBlockState, len(target.Blocks))
			out := make(chan *sharedPullerState, 1)
			if err := f.handleFile(t.Context(), target, in); err != nil {
				t.Fatal(err)
			}
			close(in)
			f.copierRoutine(t.Context(), in, pulls, out)
			state := <-out
			defer cleanupSharedPullerState(state)
			if err := state.failed(); err != nil {
				t.Fatal(err)
			}
			if p := state.Progress(); p.CopiedFromOriginShifted != tc.shifted || p.CopiedFromOrigin != tc.shifted || p.CopiedFromElsewhere != 0 {
				t.Fatalf("unexpected progress: %+v, want %d shifted", p, tc.shifted)
			}
			if len(pulls) != len(target.Blocks)-tc.shifted {
				t.Fatalf("network pulls: got %d, want %d", len(pulls), len(target.Blocks)-tc.shifted)
			}
			if tc.shifted == 0 {
				return
			}
			fd, err := f.Filesystem().Open(state.tempName)
			if err != nil {
				t.Fatal(err)
			}
			defer fd.Close()
			pending := make(map[int64]bool)
			for len(pulls) > 0 {
				pending[(<-pulls).block.Offset] = true
			}
			for _, b := range target.Blocks {
				if pending[b.Offset] {
					continue
				}
				buf := make([]byte, b.Size)
				if n, err := fd.ReadAt(buf, b.Offset); err != nil || n != len(buf) {
					t.Fatalf("read copied data: %d, %v", n, err)
				}
				if !bytes.Equal(buf, payload[b.Offset : b.Offset+int64(b.Size)]) {
					t.Fatalf("wrong data at %d", b.Offset)
				}
			}
		})
	}
}
