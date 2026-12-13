// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package weakhash

import (
	"bytes"
	"context"
	"errors"
	"hash/adler32"
	"io"
	"math/rand"
	"slices"
	"testing"
)

func TestFinderMatchesEveryWindow(t *testing.T) {
	data := make([]byte, 66000)
	rand.New(rand.NewSource(1)).Read(data)
	for _, size := range []int{1, 7, 257, 65521, 65529} {
		hashes := []uint32{0}
		want := make(map[uint32][]int64)
		for _, off := range []int{0, 1, 100, min(65535, len(data)-size), len(data) - size} {
			h := adler32.Checksum(data[off : off+size])
			hashes = append(hashes, h)
			want[h] = nil
		}
		for off := 0; off <= len(data)-size; off++ {
			h := adler32.Checksum(data[off : off+size])
			if hits, ok := want[h]; ok && len(hits) < maxHits {
				want[h] = append(hits, int64(off))
			}
		}
		f, err := NewFinder(t.Context(), bytes.NewReader(data), int64(len(data)), size, hashes, Limits{1 << 20, 2 << 20, 1 << 20, 100})
		if err != nil {
			t.Fatal(err)
		}
		for h, offsets := range want {
			if !slices.Equal(f.Offsets(h), offsets) {
				t.Fatalf("size %d hash %x: got %v, want %v", size, h, f.Offsets(h), offsets)
			}
		}
		if f.Stats().Windows != int64(len(data)-size+1) {
			t.Fatal("wrong window count")
		}
	}
}

func TestFinderFirstTenAndBudgets(t *testing.T) {
	data := bytes.Repeat([]byte{9}, 100)
	h := adler32.Checksum(data[:4])
	f, err := NewFinder(t.Context(), bytes.NewReader(data), int64(len(data)), 4, []uint32{h}, Limits{20, 24, 4, 1})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.Offsets(h), []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) || f.Stats().ScanBytes != 20 {
		t.Fatalf("cap or scan budget violated: %+v", f.Stats())
	}
	buf := make([]byte, 4)
	if err := f.ReadCandidate(t.Context(), 9, buf); err != nil || !bytes.Equal(buf, data[:4]) {
		t.Fatalf("candidate: %v", err)
	}
	if err := f.ReadCandidate(t.Context(), 0, buf); !errors.Is(err, ErrBudget) {
		t.Fatalf("expected budget exhaustion, got %v", err)
	}
	if f.Stats().ReadBytes != 24 || f.Stats().SHABytes != 4 {
		t.Fatalf("budget counters: %+v", f.Stats())
	}
}

func TestFinderCancellationAndShortRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	limits := Limits{100, 100, 100, 2}
	r := bytes.NewReader([]byte("abc"))
	if _, err := NewFinder(ctx, r, 3, 3, []uint32{1}, limits); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if _, err := NewFinder(t.Context(), r, 10, 4, []uint32{1}, limits); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short read: %v", err)
	}
	f, err := NewFinder(t.Context(), r, 3, 4, []uint32{1}, limits)
	if err != nil || f.Stats().ReadBytes != 0 {
		t.Fatalf("small source: %v", err)
	}
}

func TestFinderDiagnosticBudgetReason(t *testing.T) {
	data := bytes.Repeat([]byte{9}, 100)
	h := adler32.Checksum(data[:4])
	for _, tc := range []struct {
		name   string
		limits Limits
		reason string
	}{
		{"sha", Limits{20, 100, 4, 1}, "sha_budget"},
		{"read", Limits{20, 24, 100, 1}, "read_budget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var scan Stats
			f, err := NewFinderWithStats(t.Context(), bytes.NewReader(data), int64(len(data)), 4, []uint32{h}, tc.limits, &scan)
			if err != nil {
				t.Fatal(err)
			}
			if scan.ScanBytes != 20 || scan.ActualReadBytes != 20 || scan.ReadCalls != 2 || scan.Hits != 10 || scan.DiscardedHits != 7 || scan.Windows != 17 {
				t.Fatalf("scan counters: %+v", scan)
			}
			buf := make([]byte, 4)
			if err := f.ReadCandidate(t.Context(), 0, buf); err != nil {
				t.Fatal(err)
			}
			if err := f.ReadCandidate(t.Context(), 1, buf); !errors.Is(err, ErrBudget) {
				t.Fatalf("expected budget error, got %v", err)
			}
			stats := f.Stats()
			if stats.BudgetReason != tc.reason || stats.SHABytes != 4 || stats.ReadCalls != 3 || stats.ReadBytes != 24 || stats.ActualReadBytes != 24 {
				t.Fatalf("candidate counters: %+v", stats)
			}
		})
	}
}

func TestFinderDiagnosticFailedScan(t *testing.T) {
	var stats Stats
	f, err := NewFinderWithStats(t.Context(), bytes.NewReader([]byte("abc")), 10, 4, []uint32{1}, Limits{100, 100, 100, 1}, &stats)
	if f != nil || !errors.Is(err, io.EOF) {
		t.Fatalf("expected failed scan, got %v, %v", f, err)
	}
	if stats.ScanBytes != 4 || stats.ReadBytes != 4 || stats.ActualReadBytes != 3 || stats.ReadCalls != 1 || stats.Windows != 0 {
		t.Fatalf("partial scan counters: %+v", stats)
	}
}

func TestFinderIndependentReadChunks(t *testing.T) {
	const w = 128 << 10
	data := make([]byte, 2*w+17)
	rand.New(rand.NewSource(44)).Read(data)
	hash := adler32.Checksum(data[17 : 17+w])
	limits := Limits{int64(len(data)), int64(len(data)) + w, w, 1}
	var expected []int64
	for _, scan := range []int{64 << 10, 1 << 20} {
		for _, candidate := range []int{64 << 10, 1 << 20} {
			f, err := newFinderWithChunks(t.Context(), bytes.NewReader(data), int64(len(data)), w, []uint32{hash}, limits, nil, scan, candidate)
			if err != nil {
				t.Fatal(err)
			}
			offsets := f.Offsets(hash)
			if expected == nil {
				expected = slices.Clone(offsets)
			}
			if !slices.Equal(offsets, expected) || !slices.Contains(offsets, int64(17)) {
				t.Fatalf("Chunk sizes changed offsets: %v", offsets)
			}
			buf := make([]byte, w)
			if err := f.ReadCandidate(t.Context(), 17, buf); err != nil || !bytes.Equal(buf, data[17:17+w]) {
				t.Fatalf("Candidate data: %v", err)
			}
			s := f.Stats()
			scanCalls := int64((w+scan-1)/scan + (len(data)-w+scan-1)/scan)
			candidateCalls := int64((w + candidate - 1) / candidate)
			if s.ScanReadCalls != scanCalls || s.CandidateReads != candidateCalls || s.ReadCalls != scanCalls+candidateCalls ||
				s.ReadBytes != limits.ReadBytes || s.SHABytes != w || s.Windows != int64(len(data)-w+1) {
				t.Fatalf("Unexpected counters: %+v", s)
			}
		}
	}
}
