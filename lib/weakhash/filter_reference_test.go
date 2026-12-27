// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package weakhash

// Test-only pre-filter RC5 reference copied from the accepted production
// blob 51d60e50319eaaf78a67e132074166e7f373ec4c. Only names and the
// redundant public constructors are changed. No production switch.

import (
	"context"
	"hash/adler32"
	"io"
)

// unfilteredFinder belongs to a single goroutine and a single source file.
type unfilteredFinder struct {
	reader         io.ReaderAt
	size           int64
	window         int
	offsets        map[uint32][]int64
	limits         Limits
	stats          Stats
	scanChunk      int
	candidateChunk int
}

// Keep chunk selection independent of the resource limits. Production uses
// the historical sizes until controlled comparisons justify a change.
func newUnfilteredFinderWithChunks(ctx context.Context, r io.ReaderAt, size int64, window int, hashes []uint32, limits Limits, scanStats *Stats, scanChunk, candidateChunk int) (*unfilteredFinder, error) {
	if scanStats != nil {
		*scanStats = Stats{}
	}
	if window <= 0 || window > 16<<20 || size < 0 || limits.Hashes <= 0 || len(hashes) > limits.Hashes ||
		scanChunk <= 0 || scanChunk > 1<<20 || candidateChunk <= 0 || candidateChunk > 1<<20 {
		return nil, ErrBudget
	}
	f := &unfilteredFinder{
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

func (f *unfilteredFinder) record(hash uint32, offset int64) {
	f.stats.Windows++
	if hits, ok := f.offsets[hash]; ok {
		if len(hits) < maxHits {
			f.offsets[hash] = append(hits, offset)
			f.stats.Hits++
		} else {
			f.stats.DiscardedHits++
		}
	}
}

func (f *unfilteredFinder) Offsets(hash uint32) []int64 {
	return f.offsets[hash]
}

func (f *unfilteredFinder) Stats() Stats {
	return f.stats
}

// ReadCandidate fills the exact full-block buffer, reserving the SHA budget
// before reading. The caller must SHA-check the buffer before writing it.
func (f *unfilteredFinder) ReadCandidate(ctx context.Context, offset int64, buf []byte) error {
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

func (f *unfilteredFinder) read(ctx context.Context, buf []byte, offset int64, scan bool) error {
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
