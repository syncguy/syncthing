// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package weakhash

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"
)

// This oracle deliberately uses neither the production rolling recurrence
// nor hash/adler32. The small fixture permits recomputation of every window.
func stage10Adler(p []byte) uint32 {
	var a, b uint64 = 1, 0
	for _, x := range p {
		a = (a + uint64(x)) % 65521
		b = (b + a) % 65521
	}
	return uint32(b<<16 | a)
}

type stage10ReadTrace struct {
	r     io.ReaderAt
	bytes int64
	calls int64
}

func (r *stage10ReadTrace) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.r.ReadAt(p, off)
	r.bytes += int64(n)
	r.calls++
	return n, err
}

func TestRC2Stage10FinderOracle(t *testing.T) {
	data := make([]byte, 521)
	for i := range data {
		data[i] = byte((i*i + 17*i + 3) % 251)
	}
	for _, width := range []int{1, 4, 17, 129} {
		t.Run(string(rune('A'+width%26)), func(t *testing.T) {
			end := len(data) - 3
			want := make(map[uint32][]int64)
			var keys []uint32
			for pos := 0; pos+width <= end; pos++ {
				h := stage10Adler(data[pos : pos+width])
				if _, ok := want[h]; !ok {
					keys = append(keys, h)
				}
				if len(want[h]) < 10 {
					want[h] = append(want[h], int64(pos))
				}
			}
			keys = append(keys, 0)
			trace := &stage10ReadTrace{r: bytes.NewReader(data)}
			limits := Limits{ScanBytes: int64(end), ReadBytes: int64(end + width), SHABytes: int64(width), Hashes: len(keys)}
			f, err := NewFinder(t.Context(), trace, int64(len(data)), width, keys, limits)
			if err != nil {
				t.Fatal(err)
			}
			if len(f.Offsets(0)) != 0 {
				t.Fatal("zero weak signature was indexed")
			}
			var hits int64
			for h, offsets := range want {
				if !slices.Equal(f.Offsets(h), offsets) {
					t.Fatalf("width=%d weak=%x got=%v want=%v", width, h, f.Offsets(h), offsets)
				}
				hits += int64(len(offsets))
			}
			s := f.Stats()
			if s.Windows != int64(end-width+1) || s.Hits != hits || s.DiscardedHits != s.Windows-hits ||
				s.ScanBytes != int64(end) || trace.bytes != int64(end) ||
				s.ActualReadBytes != trace.bytes || s.ReadCalls != trace.calls {
				t.Fatalf("scan trace: %+v, measured bytes=%d calls=%d", s, trace.bytes, trace.calls)
			}
			pos := int64(7)
			buf := make([]byte, width)
			if err := f.ReadCandidate(t.Context(), pos, buf); err != nil || !bytes.Equal(buf, data[pos:pos+int64(width)]) {
				t.Fatalf("candidate read: %v", err)
			}
			beforeBytes, beforeCalls := trace.bytes, trace.calls
			if err := f.ReadCandidate(t.Context(), pos+1, buf); !errors.Is(err, ErrBudget) {
				t.Fatalf("expected budget error: %v", err)
			}
			s = f.Stats()
			if trace.bytes != int64(end+width) || trace.bytes != beforeBytes || trace.calls != beforeCalls ||
				s.ActualReadBytes != trace.bytes || s.ReadCalls != trace.calls || s.SHABytes != int64(width) {
				t.Fatalf("candidate trace: %+v, measured bytes=%d calls=%d", s, trace.bytes, trace.calls)
			}
			t.Logf("width=%d windows=%d hits=%d discarded=%d actualReadBytes=%d actualReadCalls=%d", width, s.Windows, s.Hits, s.DiscardedHits, trace.bytes, trace.calls)
		})
	}
}
