// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type stage10IOTrace struct {
	readBytes int64
	readCalls int
	writes    []int64
}

type stage10TraceFS struct {
	fs.Filesystem
	name  string
	trace *stage10IOTrace
}

func (f stage10TraceFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.name {
		return fd, err
	}
	return &stage10TraceFile{File: fd, trace: f.trace}, nil
}

type stage10TraceFile struct {
	fs.File
	trace *stage10IOTrace
}

func (f *stage10TraceFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.trace.readBytes += int64(n)
	f.trace.readCalls++
	return n, err
}

func (f *stage10TraceFile) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	if n == len(p) && err == nil {
		f.trace.writes = append(f.trace.writes, off)
	}
	return n, err
}

func TestRC2Stage10FinderMeasuredIO(t *testing.T) {
	f, state := rollingDeadlineFixture(t)
	const w = protocol.MinBlockSize
	trace := &stage10IOTrace{}
	dst, err := state.tempFile()
	must(t, err)
	dst.fd = &stage10TraceFile{File: dst.fd, trace: trace}
	src := stage10TraceFS{Filesystem: f.Filesystem(), name: state.curFile.Name, trace: trace}

	// Nonzero target positions only. Two different failures must return
	// their exact positions to the network, not an index into this suffix.
	pending := slices.Clone(state.blocks[1:7])
	pending[2].WeakHash = 0
	pending[4].WeakHash = pending[5].WeakHash
	remaining := f.copyShiftedBlocks(t.Context(), state, pending, src)
	if state.failed() != nil {
		t.Fatal(state.failed())
	}
	wantWrites := []int64{w, 2 * w, 4 * w, 6 * w}
	if !slices.Equal(trace.writes, wantWrites) {
		t.Fatalf("actual WriteAt positions %v, want %v", trace.writes, wantWrites)
	}
	wantReads := state.curFile.Size + 5*w
	if trace.readBytes != wantReads {
		t.Fatalf("actual source bytes=%d want=%d, calls=%d", trace.readBytes, wantReads, trace.readCalls)
	}
	if len(remaining) != 2 || remaining[0].Offset != 3*w || remaining[1].Offset != 5*w {
		t.Fatalf("wrong remainder: %+v", remaining)
	}
	fd, err := f.Filesystem().Open(state.tempName)
	must(t, err)
	defer fd.Close()
	for _, pos := range wantWrites {
		buf := make([]byte, w)
		n, err := fd.ReadAt(buf, pos)
		must(t, err)
		strong := sha256.Sum256(buf)
		if n != len(buf) || !bytes.Equal(strong[:], state.file.Blocks[pos/w].Hash) {
			t.Fatalf("incorrect copied bytes at offset %d", pos)
		}
	}
	pulls := make(chan pullBlockState, len(remaining))
	for _, b := range remaining {
		if !dispatchPull(t.Context(), state.sharedPullerState, b, pulls) {
			t.Fatal("network ticket not dispatched")
		}
	}
	for _, pos := range []int64{3 * w, 5 * w} {
		ticket := <-pulls
		if ticket.block.Offset != pos || ticket.index != int(pos/w) {
			t.Fatalf("wrong network position: index=%d offset=%d", ticket.index, ticket.block.Offset)
		}
		state.completeTicket(t.Context(), ticket, pullResult{})
	}
	t.Logf("measured source bytes=%d read calls=%d actual writes=%v network offsets=%v", trace.readBytes, trace.readCalls, trace.writes, []int64{3 * w, 5 * w})
}
