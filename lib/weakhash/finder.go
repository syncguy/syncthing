// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package weakhash finds shifted full blocks using the historical Adler-32
// signature. Offsets are hints only; callers must verify SHA-256 on the
// exact bytes they write. No strong hashes are computed in the rolling window.
package weakhash

import (
	"context"
	"errors"
	"hash/adler32"
	"io"
)

const (
	maxHits               = 10
	mod                   = 65521
	defaultScanChunk      = 64 << 10
	defaultCandidateChunk = 64 << 10
)

// Limits bound a single search. ReadBytes includes the scan and candidate
// rereads. SHABytes reserves input for one strong verification per candidate.
type Limits struct {
	ScanBytes int64
	ReadBytes int64
	SHABytes  int64
	Hashes    int
}

var ErrBudget = errors.New("rolling Adler-32 budget exhausted")

type Stats struct {
	ScanBytes int64
	ReadBytes int64
	SHABytes  int64
	Windows   int64
	Hits      int64

	// Diagnostic counters do not change the existing budget accounting.
	ReadCalls       int64
	ScanReadCalls   int64
	CandidateReads  int64
	ActualReadBytes int64
	DiscardedHits   int64
	BudgetReason    string
}

// Finder belongs to a single goroutine and a single source file.
type Finder struct {
	reader         io.ReaderAt
	size           int64
	window         int
	offsets        map[uint32][]int64
	filter         [1024]uint64
	limits         Limits
	stats          Stats
	scanChunk      int
	candidateChunk int
}

// NewFinder records the first ten offsets per nonzero weak hash, in ascending
// order. A scan byte limit may truncate the search to a prefix of the source.
func NewFinder(ctx context.Context, r io.ReaderAt, size int64, window int, hashes []uint32, limits Limits) (*Finder, error) {
	return NewFinderWithStats(ctx, r, size, window, hashes, limits, nil)
}

// NewFinderWithStats also reports partial scan statistics on failure.
// As with NewFinder, a failed scan never returns a usable Finder.
func NewFinderWithStats(ctx context.Context, r io.ReaderAt, size int64, window int, hashes []uint32, limits Limits, scanStats *Stats) (*Finder, error) {
	return newFinderWithChunks(ctx, r, size, window, hashes, limits, scanStats, defaultScanChunk, defaultCandidateChunk)
}

// Keep chunk selection independent of the resource limits. Production uses
// the historical sizes until controlled comparisons justify a change.
func newFinderWithChunks(ctx context.Context, r io.ReaderAt, size int64, window int, hashes []uint32, limits Limits, scanStats *Stats, scanChunk, candidateChunk int) (*Finder, error) {
	if scanStats != nil {
		*scanStats = Stats{}
	}
	if window <= 0 || window > 16<<20 || size < 0 || limits.Hashes <= 0 || len(hashes) > limits.Hashes ||
		scanChunk <= 0 || scanChunk > 1<<20 || candidateChunk <= 0 || candidateChunk > 1<<20 {
		return nil, ErrBudget
	}
	f := &Finder{
		reader: r, size: size, window: window, limits: limits, offsets: make(map[uint32][]int64),
		scanChunk: scanChunk, candidateChunk: candidateChunk,
	}
	if scanStats != nil {
		defer func() { *scanStats = f.stats }()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, h := range hashes {
		if h != 0 {
			f.offsets[h] = nil
			idx := uint16(h ^ (h >> 16))
			f.filter[idx>>6] |= uint64(1) << (idx & 63)
		}
	}
	end := min(size, limits.ScanBytes, limits.ReadBytes)
	if len(f.offsets) == 0 || end < int64(window) {
		return f, nil
	}

	// Initialize once, instead of rehashing the growing window for every
	// chunk. The ring retains the outgoing byte, not a second copy of the file.
	ring := make([]byte, window)
	if err := f.read(ctx, ring, 0, true); err != nil {
		return nil, err
	}
	sum := adler32.Checksum(ring)
	a, b := sum&0xffff, sum>>16
	n := uint32(window) % mod
	pos := 0
	f.record(sum, 0)
	buf := make([]byte, f.scanChunk)
	for off := int64(window); off < end; {
		part := buf[:int(min(int64(len(buf)), end-off))]
		if err := f.read(ctx, part, off, true); err != nil {
			return nil, err
		}
		for i, in := range part {
			if i%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			out := uint32(ring[pos])
			ring[pos] = in
			pos++
			if pos == window {
				pos = 0
			}
			a = (a + mod + uint32(in) - out) % mod
			b = (b + mod + a - 1 - n*out%mod) % mod
			f.record(b<<16|a, off+int64(i)-int64(window)+1)
		}
		off += int64(len(part))
	}
	return f, ctx.Err()
}

func (f *Finder) record(hash uint32, offset int64) {
	f.stats.Windows++
	idx := uint16(hash ^ (hash >> 16))
	if f.filter[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
		return
	}
	if hits, ok := f.offsets[hash]; ok {
		if len(hits) < maxHits {
			f.offsets[hash] = append(hits, offset)
			f.stats.Hits++
		} else {
			f.stats.DiscardedHits++
		}
	}
}

func (f *Finder) Offsets(hash uint32) []int64 {
	return f.offsets[hash]
}

func (f *Finder) Stats() Stats {
	return f.stats
}

// ReadCandidate fills the exact full-block buffer, reserving the SHA budget
// before reading. The caller must SHA-check the buffer before writing it.
func (f *Finder) ReadCandidate(ctx context.Context, offset int64, buf []byte) error {
	if len(buf) != f.window || offset < 0 || offset > f.size-int64(f.window) {
		return io.ErrUnexpectedEOF
	}
	n := int64(len(buf))
	if n > f.limits.SHABytes-f.stats.SHABytes {
		f.stats.BudgetReason = "sha_budget"
		return ErrBudget
	}
	if n > f.limits.ReadBytes-f.stats.ReadBytes {
		f.stats.BudgetReason = "read_budget"
		return ErrBudget
	}
	f.stats.SHABytes += n
	return f.read(ctx, buf, offset, false)
}

func (f *Finder) read(ctx context.Context, buf []byte, offset int64, scan bool) error {
	chunk := f.candidateChunk
	if scan {
		chunk = f.scanChunk
	}
	for len(buf) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := buf[:min(len(buf), chunk)]
		n, err := f.reader.ReadAt(part, offset)
		f.stats.ReadCalls++
		if scan {
			f.stats.ScanReadCalls++
		} else {
			f.stats.CandidateReads++
		}
		f.stats.ActualReadBytes += int64(n)
		// Charge requested bytes conservatively, including a failed read.
		f.stats.ReadBytes += int64(len(part))
		if scan {
			f.stats.ScanBytes += int64(len(part))
		}
		if n != len(part) {
			if err != nil {
				return err
			}
			return io.ErrUnexpectedEOF
		}
		if err != nil && err != io.EOF {
			return err
		}
		offset += int64(n)
		buf = buf[n:]
	}
	return ctx.Err()
}
