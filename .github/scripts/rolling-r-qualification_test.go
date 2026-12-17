// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"errors"
	"hash/adler32"
	"io"
	"syscall"
	"math/rand"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

func qualificationFixture(t *testing.T) (*sendReceiveFolder, copyBlocksState, []byte, []byte) {
	t.Helper()
	const size = protocol.MinBlockSize
	payload := make([]byte, 8*size+17)
	rand.New(rand.NewSource(87)).Read(payload)
	oldData := append([]byte("shift"), payload...)
	oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), size, int64(len(oldData)), nil)
	if err != nil {
		t.Fatal(err)
	}
	old := protocol.FileInfo{Name: "rolling-qualification.bin", Size: int64(len(oldData)), RawBlockSize: size, Blocks: oldBlocks}
	old.BlocksHash = protocol.BlocksHash(old.Blocks)
	_, f := setupSendReceiveFolder(t, old)
	f.WeakHashMinSizeMiB = 1
	f.blockPullReorderer = inOrderBlockPullReorderer{}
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
	in := make(chan copyBlocksState, 1)
	if err := f.handleFile(t.Context(), target, in); err != nil {
		t.Fatal(err)
	}
	state := <-in
	t.Cleanup(func() { cleanupSharedPullerState(state.sharedPullerState) })
	if len(state.blocks) != 9 || state.blocks[8].Size != 17 {
		t.Fatalf("unexpected fixture blocks: %d", len(state.blocks))
	}
	return f, state, oldData, payload
}

func qualificationReleased(t *testing.T, state copyBlocksState) {
	t.Helper()
	state.mut.RLock()
	defer state.mut.RUnlock()
	if state.rollingCancel != nil {
		t.Fatal("cancel callback leaked")
	}
}

func qualificationPending(t *testing.T, remaining, expected []protocol.BlockInfo) {
	t.Helper()
	if len(remaining) != len(expected) {
		t.Fatalf("pending count %d, want %d", len(remaining), len(expected))
	}
	for i, b := range remaining {
		if b.Offset != expected[i].Offset || !bytes.Equal(b.Hash, expected[i].Hash) {
			t.Fatalf("pending block %d changed", i)
		}
	}
}

func qualificationFailedFinish(t *testing.T, f *sendReceiveFolder, state copyBlocksState, oldData []byte) {
	t.Helper()
	if !state.releaseProducer() {
		t.Fatal("producer retained after failure")
	}
	finish := make(chan *sharedPullerState, 1)
	finish <- state.sharedPullerState
	close(finish)
	updates := make(chan dbUpdateJob, 1)
	f.finisherRoutine(t.Context(), finish, updates, make(chan string, 1))
	if len(updates) != 0 {
		t.Fatal("failed file was published")
	}
	state.mut.RLock()
	closed, writer := state.closed, state.writer
	state.mut.RUnlock()
	if !closed || writer != nil {
		t.Fatal("failed file not closed")
	}
	fd, err := f.Filesystem().Open(state.curFile.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	data, err := io.ReadAll(fd)
	if err != nil || !bytes.Equal(data, oldData) {
		t.Fatalf("old file changed: %v", err)
	}
}

func TestRollingQualificationFolderContextCancellation(t *testing.T) {
	for _, phase := range []string{"scan", "candidate"} {
		t.Run(phase, func(t *testing.T) {
			f, state, oldData, _ := qualificationFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// NewFinder reads sequential 64 KiB chunks. The first read after
			// the entire old file is the first candidate reread.
			stopRead := 3
			if phase == "candidate" {
				stopRead = (len(oldData)+(64<<10)-1)/(64<<10) + 1
			}
			reads := 0
			ffs := rollingFailFilesystem{
				Filesystem: f.Filesystem(),
				name: state.curFile.Name,
				onRead: func() {
					reads++
					if reads == stopRead {
						cancel()
					}
				},
			}
			pending := state.blocks[:8]
			expected := append([]protocol.BlockInfo(nil), pending...)
			released := 0
			remaining := f.copyShiftedBlocksWithRelease(ctx, state, pending, ffs, func() { released++ }, nil)
			if released != 1 {
				t.Fatal("search did not release exactly once")
			}
			if ctx.Err() != context.Canceled || reads != stopRead {
				t.Fatalf("cancel at %s: reads %d want %d, error %v", phase, reads, stopRead, ctx.Err())
			}
			qualificationPending(t, remaining, expected)
			if p := state.Progress(); p.CopiedFromOrigin != 0 || p.Pulled != 0 || len(state.Available()) != 0 {
				t.Fatalf("false progress: %+v", p)
			}
			qualificationReleased(t, state)
			// Mirror the real copier's post-search context failure before
			// invoking the actual finisher. This is not a config-commit test.
			state.fail(ctx.Err())
			qualificationFailedFinish(t, f, state, oldData)
			t.Logf("canceled %s at read %d, no completed blocks, slot released", phase, reads)
		})
	}
}

type qualificationFaultWriter struct {
	fs.File
	calls int
	short bool
	err error
}

func (w *qualificationFaultWriter) WriteAt(p []byte, off int64) (int, error) {
	w.calls++
	if w.calls == 2 {
		if w.short {
			n, err := w.File.WriteAt(p[:len(p)/2], off)
			return n, err
		}
		return 0, w.err
	}
	return w.File.WriteAt(p, off)
}

func TestRollingQualificationWriteFailure(t *testing.T) {
	for _, short := range []bool{true, false} {
		name := "error"
		if short {
			name = "short"
		}
		t.Run(name, func(t *testing.T) {
			f, state, oldData, payload := qualificationFixture(t)
			dst, err := state.tempFile()
			if err != nil {
				t.Fatal(err)
			}
			wantErr := errors.New("injected temporary file write error")
			if short {
				wantErr = io.ErrShortWrite
			}
			w := &qualificationFaultWriter{File: dst.fd, short: short, err: wantErr}
			dst.fd = w
			pending := state.blocks[:8]
			expected := append([]protocol.BlockInfo(nil), pending[1:]...)
			released := 0
			remaining := f.copyShiftedBlocksWithRelease(t.Context(), state, pending, f.Filesystem(), func() { released++ }, nil)
			if released != 1 {
				t.Fatal("search did not release exactly once")
			}
			if w.calls != 2 || !errors.Is(state.failed(), wantErr) {
				t.Fatalf("write failure: calls %d, error %v, want %v", w.calls, state.failed(), wantErr)
			}
			qualificationPending(t, remaining, expected)
			p := state.Progress()
			if p.CopiedFromOrigin != 1 || p.CopiedFromOriginShifted != 1 || p.Pulled != 0 || p.Pulling != 0 {
				t.Fatalf("incorrect progress: %+v", p)
			}
			if a := state.Available(); len(a) != 1 || a[0] != 0 {
				t.Fatalf("incorrect available blocks: %v", a)
			}
			buf := make([]byte, protocol.MinBlockSize)
			if n, err := w.ReadAt(buf, 0); n != len(buf) || err != nil || !bytes.Equal(buf, payload[:len(buf)]) {
				t.Fatalf("verified first write corrupted: %d %v", n, err)
			}
			qualificationReleased(t, state)
			qualificationFailedFinish(t, f, state, oldData)
			t.Logf("%s write after one successful block: no false completion, slot released", name)
		})
	}
}

func TestRollingQualificationENOSPCReleasesActiveImage(t *testing.T) {
	f, state, oldData, _ := qualificationFixture(t)
	p := newRollingPipeline()
	p.mu.Lock()
	lease := p.admitLocked(state.file.Size, 1)
	p.mu.Unlock()
	if lease == nil {
		t.Fatal("first image not admitted")
	}
	defer lease.close()
	lease.releasePreparation()
	state.rollingLease = lease
	dst, err := state.tempFile()
	if err != nil {
		t.Fatal(err)
	}
	writer := &qualificationFaultWriter{File: dst.fd, err: syscall.ENOSPC}
	dst.fd = writer
	pending := state.blocks[:8]
	released := 0
	_ = f.copyShiftedBlocksWithRelease(t.Context(), state, pending, f.Filesystem(), func() { released++ }, nil)
	if writer.calls != 2 || released != 1 || !errors.Is(state.failed(), syscall.ENOSPC) {
		t.Fatalf("ENOSPC not propagated: calls=%d released=%d err=%v", writer.calls, released, state.failed())
	}
	p.mu.Lock()
	blocked := p.admitLocked(state.file.Size, 1)
	p.mu.Unlock()
	if blocked != nil {
		blocked.close()
		t.Fatal("failed image released its active slot before failed finish")
	}
	qualificationReleased(t, state)
	qualificationFailedFinish(t, f, state, oldData)
	// The finisher must retire the lease itself; a manual close would
	// conceal a leaked reservation and incorrectly pass the N=1 check.
	p.mu.Lock()
	next := p.admitLocked(state.file.Size, 1)
	p.mu.Unlock()
	if next == nil {
		t.Fatal("ENOSPC retained capacity; next image cannot enter with N=1")
	}
	next.releasePreparation()
	next.close()
}
