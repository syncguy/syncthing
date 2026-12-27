// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package weakhash

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/adler32"
	"io"
	"math/rand"
	"slices"
	"testing"
)

type filterRead struct {
	offset int64
	length int
	n      int
}

type filterTrace struct {
	io.ReaderAt
	reads []filterRead
	fail  int
	stop  func()
}

func (r *filterTrace) ReadAt(p []byte, off int64) (int, error) {
	if r.fail > 0 && len(r.reads)+1 == r.fail {
		r.reads = append(r.reads, filterRead{off, len(p), 0})
		return 0, io.ErrUnexpectedEOF
	}
	n, err := r.ReaderAt.ReadAt(p, off)
	r.reads = append(r.reads, filterRead{off, len(p), n})
	if r.stop != nil {
		r.stop()
	}
	return n, err
}

func filterFixture(n, width, count int) ([]byte, []uint32) {
	rng := rand.New(rand.NewSource(172))
	data := make([]byte, n)
	rng.Read(data)
	seen := make(map[uint32]bool)
	keys := make([]uint32, 0, count)
	add := func(h uint32) {
		if h != 0 && !seen[h] {
			keys = append(keys, h)
			seen[h] = true
		}
	}
	add(adler32.Checksum(data[:width]))
	add(adler32.Checksum(data[n-width:]))
	for len(keys) < count {
		if len(keys)%2 == 0 {
			pos := rng.Intn(n - width + 1)
			add(adler32.Checksum(data[pos : pos+width]))
		} else {
			add(rng.Uint32())
		}
	}
	return data, keys
}

func TestRC6FilterExactOracle(t *testing.T) {
	for _, count := range []int{7, 1914, 10000} {
		t.Run(fmt.Sprintf("keys-%d", count), func(t *testing.T) {
			const width = 257
			const scan = 97
			const candidate = 61
			data, hashes := filterFixture(20173, width, count)
			hashes = append(hashes, 0, hashes[0], hashes[1])
			limits := Limits{int64(len(data)), int64(len(data)) + int64(len(data))*width, int64(len(data)) * width, len(hashes)}
			a, b := &filterTrace{ReaderAt: bytes.NewReader(data)}, &filterTrace{ReaderAt: bytes.NewReader(data)}
			f, err := newFinderWithChunks(t.Context(), a, int64(len(data)), width, hashes, limits, nil, scan, candidate)
			if err != nil {
				t.Fatal(err)
			}
			ref, err := newUnfilteredFinderWithChunks(t.Context(), b, int64(len(data)), width, hashes, limits, nil, scan, candidate)
			if err != nil {
				t.Fatal(err)
			}
			want := make(map[uint32][]int64, count)
			for _, h := range hashes {
				if h != 0 {
					want[h] = nil
				}
			}
			var hits, discarded int64
			for pos := 0; pos+width <= len(data); pos++ {
				h := stage10Adler(data[pos : pos+width])
				if offsets, ok := want[h]; ok {
					if len(offsets) < maxHits {
						want[h] = append(offsets, int64(pos))
						hits++
					} else {
						discarded++
					}
				}
			}
			if len(f.offsets) != len(want) || len(ref.offsets) != len(want) || len(f.Offsets(0)) != 0 {
				t.Fatal("indexed invalid or missing key")
			}
			for h, offsets := range want {
				if !slices.Equal(f.Offsets(h), offsets) || !slices.Equal(ref.Offsets(h), offsets) {
					t.Fatalf("key %08x: filter=%v ref=%v oracle=%v", h, f.Offsets(h), ref.Offsets(h), offsets)
				}
			}
			if !slices.Contains(f.Offsets(hashes[0]), int64(0)) || !slices.Contains(f.Offsets(hashes[1]), int64(len(data)-width)) {
				t.Fatal("first or last window missed")
			}
			stats := f.Stats()
			if stats != ref.Stats() || stats.Windows != int64(len(data)-width+1) || stats.Hits != hits || stats.DiscardedHits != discarded ||
				stats.ScanBytes != int64(len(data)) || stats.ReadBytes != int64(len(data)) || stats.ActualReadBytes != int64(len(data)) ||
				!slices.Equal(a.reads, b.reads) {
				t.Fatalf("scan stats or read trace differ: %+v vs %+v", stats, ref.Stats())
			}
			offsets := make([]int64, 0, hits)
			for _, positions := range want {
				offsets = append(offsets, positions...)
			}
			slices.Sort(offsets)
			buf, other := make([]byte, width), make([]byte, width)
			for _, pos := range offsets {
				if err := f.ReadCandidate(t.Context(), pos, buf); err != nil {
					t.Fatal(err)
				}
				if err := ref.ReadCandidate(t.Context(), pos, other); err != nil {
					t.Fatal(err)
				}
				expected := sha256.Sum256(data[pos : pos+width])
				if sha256.Sum256(buf) != expected || sha256.Sum256(other) != expected {
					t.Fatal("strong candidate bytes differ")
				}
			}
			if f.Stats() != ref.Stats() || !slices.Equal(a.reads, b.reads) {
				t.Fatal("candidate stats or read trace differ")
			}
			t.Logf("keys=%d windows=%d retained=%d discarded=%d SHA candidates=%d", count, stats.Windows, hits, discarded, len(offsets))
		})
	}
}

func TestRC6FilterAllBitsAndFoldCollision(t *testing.T) {
	// Every folded bit, including 0/63/64/65535, must be populated.
	keys := make([]uint32, 1<<16)
	for i := range keys {
		keys[i] = 1<<16 | uint32(i^1)
	}
	f, err := NewFinder(t.Context(), bytes.NewReader(nil), 0, 1, keys, Limits{Hashes: len(keys)})
	if err != nil {
		t.Fatal(err)
	}
	for i, h := range keys {
		f.record(h, int64(i))
		// Same folded index but not a target key.
		f.record(h^0x20002, int64(i))
		if !slices.Equal(f.Offsets(h), []int64{int64(i)}) || len(f.Offsets(h^0x20002)) != 0 {
			t.Fatalf("folded bit %d lost a hit or inserted false hit", i)
		}
	}
	f.record(0, 0)
	if len(f.offsets) != len(keys) || len(f.Offsets(0)) != 0 || f.Stats().Hits != int64(len(keys)) ||
		f.Stats().Windows != int64(2*len(keys)+1) || f.Stats().DiscardedHits != 0 {
		t.Fatalf("unexpected dense filter stats: %+v", f.Stats())
	}
}

func TestRC6FilterCapsAndStrongCollision(t *testing.T) {
	data := bytes.Repeat([]byte{9}, 103)
	h := adler32.Checksum(data[:4])
	f, err := newFinderWithChunks(t.Context(), bytes.NewReader(data), int64(len(data)), 4, []uint32{h, h, 0, h ^ 0x10001}, Limits{103, 103, 0, 4}, nil, 7, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.Offsets(h), []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) ||
		len(f.Offsets(h^0x10001)) != 0 || f.Stats().Hits != 10 || f.Stats().DiscardedHits != 90 || f.Stats().Windows != 100 {
		t.Fatalf("cap or fold collision: %+v", f.Stats())
	}
	// Distinct sequences, same true Adler checksum: only the SHA of the
	// target may be accepted by the caller after ReadCandidate.
	first, second := []byte{10, 10, 10}, []byte{11, 8, 11}
	h = adler32.Checksum(second)
	if adler32.Checksum(first) != h || sha256.Sum256(first) == sha256.Sum256(second) {
		t.Fatal("invalid collision fixture")
	}
	data = append(append(slices.Clone(first), 255), second...)
	f, err = NewFinder(t.Context(), bytes.NewReader(data), int64(len(data)), 3, []uint32{h, h ^ 0x10001}, Limits{7, 13, 6, 2})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.Offsets(h), []int64{0, 4}) {
		t.Fatalf("weak collision offsets: %v", f.Offsets(h))
	}
	var verified []int64
	buf := make([]byte, 3)
	for _, pos := range f.Offsets(h) {
		if err := f.ReadCandidate(t.Context(), pos, buf); err != nil {
			t.Fatal(err)
		}
		if sha256.Sum256(buf) == sha256.Sum256(second) {
			verified = append(verified, pos)
		}
	}
	if !slices.Equal(verified, []int64{4}) || f.Stats().SHABytes != 6 {
		t.Fatal("strong validation failed to reject weak collision")
	}
	if err := f.ReadCandidate(t.Context(), 0, buf); !errors.Is(err, ErrBudget) {
		t.Fatalf("SHA budget not enforced: %v", err)
	}
}

func TestRC6FilterFailureParity(t *testing.T) {
	data, hashes := filterFixture(521, 17, 7)
	for _, scenario := range []string{"scan-short", "scan-cancel", "candidate-short", "candidate-cancel", "sha-budget", "read-budget"} {
		t.Run(scenario, func(t *testing.T) {
			a, b := &filterTrace{ReaderAt: bytes.NewReader(data)}, &filterTrace{ReaderAt: bytes.NewReader(data)}
			ctxA, cancelA := context.WithCancel(t.Context())
			defer cancelA()
			ctxB, cancelB := context.WithCancel(t.Context())
			defer cancelB()
			limits := Limits{int64(len(data)), int64(len(data)) + 17, 17, len(hashes)}
			if scenario == "scan-short" {
				a.fail, b.fail = 3, 3
			} else if scenario == "scan-cancel" {
				a.stop, b.stop = cancelA, cancelB
			} else if scenario == "sha-budget" {
				limits.SHABytes = 16
			} else if scenario == "read-budget" {
				limits.ReadBytes--
			}
			var sa, sb Stats
			f, errA := newFinderWithChunks(ctxA, a, int64(len(data)), 17, hashes, limits, &sa, 13, 7)
			ref, errB := newUnfilteredFinderWithChunks(ctxB, b, int64(len(data)), 17, hashes, limits, &sb, 13, 7)
			if scenario == "scan-short" || scenario == "scan-cancel" {
				if f != nil || ref != nil || errA == nil || !errors.Is(errA, errB) || sa != sb || !slices.Equal(a.reads, b.reads) {
					t.Fatalf("failed scan parity: %+v/%v %+v/%v", sa, errA, sb, errB)
				}
				return
			}
			if errA != nil || errB != nil {
				t.Fatalf("unexpected scan error: %v %v", errA, errB)
			}
			if scenario == "candidate-short" {
				a.fail, b.fail = len(a.reads)+2, len(b.reads)+2
			} else if scenario == "candidate-cancel" {
				a.stop, b.stop = cancelA, cancelB
			}
			errA = f.ReadCandidate(ctxA, 0, make([]byte, 17))
			errB = ref.ReadCandidate(ctxB, 0, make([]byte, 17))
			if errA == nil || !errors.Is(errA, errB) || f.Stats() != ref.Stats() || !slices.Equal(a.reads, b.reads) {
				t.Fatalf("failed candidate parity: %+v/%v %+v/%v", f.Stats(), errA, ref.Stats(), errB)
			}
		})
	}
}

func BenchmarkRC6FilterPaired(b *testing.B) {
	for _, count := range []int{7, 1914, 32768} {
		const width = 257
		data, keys := filterFixture(2<<20, width, count)
		limits := Limits{int64(len(data)), int64(len(data)), 0, count}
		for _, order := range []string{"AB", "BA"} {
			modes := []string{"unfiltered", "filtered"}
			if order == "BA" {
				slices.Reverse(modes)
			}
			for _, mode := range modes {
				b.Run(fmt.Sprintf("keys-%d/%s/%s", count, order, mode), func(b *testing.B) {
					b.SetBytes(int64(len(data)))
					b.ReportAllocs()
					for b.Loop() {
						var err error
						if mode == "unfiltered" {
							_, err = newUnfilteredFinderWithChunks(b.Context(), bytes.NewReader(data), int64(len(data)), width, keys, limits, nil, defaultScanChunk, defaultCandidateChunk)
						} else {
							_, err = NewFinder(b.Context(), bytes.NewReader(data), int64(len(data)), width, keys, limits)
						}
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
