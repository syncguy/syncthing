// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"errors"
	"hash/adler32"
	"io"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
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

			iter := &rollingIteration{coord: newRollingCoordinator(time.Now)}
			if tc.busy {
				// A different file already owns the isolated test coordinator.
				iter.coord.active = &rollingGrant{}
			}
			in := make(chan copyBlocksState, 1)
			pulls := make(chan pullBlockState, len(target.Blocks))
			out := make(chan *sharedPullerState, 1)
			if err := f.handleFile(t.Context(), target, in); err != nil {
				t.Fatal(err)
			}
			cs := <-in
			in <- cs
			close(in)
			state := cs.sharedPullerState
			defer cleanupSharedPullerState(state)
			early := 0
			if tc.shifted > 0 {
				early = 1 // short tail
				if tc.mixed {
					early++ // block with absent weak hint
				}
			}
			earlyDone := make(chan error, 1)
			go func() {
				for range early {
					select {
					case ticket := <-pulls:
						if !state.beginTicket(ticket) {
							earlyDone <- errors.New("early ticket not admitted")
							return
						}
						block := ticket.block
						buf := payload[block.Offset : block.Offset+int64(block.Size)]
						err := f.verifyBuffer(buf, block)
						if err == nil {
							var dst *lockedWriterAt
							dst, err = state.tempFile()
							if err == nil {
								var n int
								n, err = dst.WriteAt(buf, block.Offset)
								if err == nil && n != len(buf) {
									err = io.ErrShortWrite
								}
							}
						}
						var result pullResult
						if err != nil {
							state.fail(err)
						} else {
							result = state.verifiedPullResult(block, buf)
						}
						finishPullTicket(t.Context(), ticket, out, result)
						if err != nil {
							earlyDone <- err
							return
						}
					case <-time.After(10 * time.Second):
						err := errors.New("early ticket not sent")
						state.fail(err)
						earlyDone <- err
						return
					}
				}
				earlyDone <- nil
			}()
			f.copierRoutine(t.Context(), in, pulls, out, iter)
			iter.sealAndWait()
			if err := <-earlyDone; err != nil {
				t.Fatal(err)
			}
			if len(pulls) > 0 {
				select {
				case <-out:
					t.Fatal("Premature finisher notification")
				default:
				}
			}
			defer func() {
				if len(pulls) > 0 {
					state.fail(errors.New("test retires outstanding network work"))
					for len(pulls) > 0 {
						finishPullTicket(t.Context(), <-pulls, out, pullResult{})
					}
				}
				select {
				case got := <-out:
					if got != state {
						t.Error("Wrong finisher state")
					}
				default:
					t.Error("No finisher notification after retiring tickets")
				}
			}()
			if err := state.failed(); err != nil {
				t.Fatal(err)
			}
			if p := state.Progress(); p.CopiedFromOriginShifted != tc.shifted || p.CopiedFromOrigin != tc.shifted || p.CopiedFromElsewhere != 0 {
				t.Fatalf("unexpected progress: %+v, want %d shifted", p, tc.shifted)
			}
			if len(pulls) != len(target.Blocks)-tc.shifted-early {
				t.Fatalf("network pulls: got %d, want %d", len(pulls), len(target.Blocks)-tc.shifted-early)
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
			for range len(pulls) {
				p := <-pulls
				pending[p.block.Offset] = true
				pulls <- p
			}
			for _, b := range target.Blocks {
				if pending[b.Offset] {
					continue
				}
				buf := make([]byte, b.Size)
				if n, err := fd.ReadAt(buf, b.Offset); err != nil || n != len(buf) {
					t.Fatalf("read copied data: %d, %v", n, err)
				}
				if !bytes.Equal(buf, payload[b.Offset:b.Offset+int64(b.Size)]) {
					t.Fatalf("wrong data at %d", b.Offset)
				}
			}
		})
	}
}

// rollingFailFilesystem injects failure at a deterministic read of the real
// old file without changing the production Finder or filesystem implementation.
type rollingFailFilesystem struct {
	fs.Filesystem
	name   string
	onRead func()
}

func (f rollingFailFilesystem) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.name {
		return fd, err
	}
	return rollingFailFile{File: fd, onRead: f.onRead}, nil
}

type rollingFailFile struct {
	fs.File
	onRead func()
}

func (f rollingFailFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.onRead()
	return n, err
}

func TestRollingFinderCancelsOnFileFailure(t *testing.T) {
	const size = protocol.MinBlockSize
	payload := make([]byte, 8*size+17)
	rand.New(rand.NewSource(43)).Read(payload)
	oldData := append([]byte("shift"), payload...)
	oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), size, int64(len(oldData)), nil)
	if err != nil {
		t.Fatal(err)
	}
	old := protocol.FileInfo{Name: "rolling-failure.bin", Size: int64(len(oldData)), RawBlockSize: size, Blocks: oldBlocks}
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
	defer cleanupSharedPullerState(state.sharedPullerState)
	if len(state.blocks) != 9 || state.blocks[8].Size != 17 {
		t.Fatalf("expected eight eligible blocks and one tail, got %d", len(state.blocks))
	}
	// Isolated scanner fault injection: unlike the production coordinator,
	// this test deliberately retains a network owner during the scan.
	tailTicket, err := state.reserveTicket(t.Context(), state.blocks[8])
	if err != nil {
		t.Fatal(err)
	}
	pending := state.blocks[:8]
	wantErr := errors.New("simulated network block failure")
	started := make(chan struct{})
	failed := make(chan struct{})
	go func() {
		select {
		case <-started:
			state.fail(wantErr)
			close(failed)
		case <-t.Context().Done():
		}
	}()

	reads := 0
	ffs := rollingFailFilesystem{
		Filesystem: f.Filesystem(),
		name:       old.Name,
		onRead: func() {
			reads++
			// Two 64 KiB reads initialize the 128 KiB window; fail after
			// the next read, while the rolling scan is still in progress.
			if reads == 3 {
				close(started)
				<-failed
			}
		},
	}
	remaining := f.copyShiftedBlocks(t.Context(), state, pending, ffs)
	if reads != 3 {
		t.Fatalf("rolling reads after failure: got %d total, want 3", reads)
	}
	if !errors.Is(state.failed(), wantErr) {
		t.Fatalf("first file error lost: %v", state.failed())
	}
	if len(remaining) != len(pending) {
		t.Fatalf("unmatched blocks: got %d, want %d", len(remaining), len(pending))
	}
	for i, b := range remaining {
		if b.Offset != target.Blocks[i].Offset {
			t.Fatalf("pending block %d changed offset: %d", i, b.Offset)
		}
	}
	if p := state.Progress(); p.CopiedFromOrigin != 0 || p.Pulled != 0 || p.Pulling != 1 {
		t.Fatalf("unexpected progress after failure: %+v", p)
	}
	state.mut.RLock()
	registered := state.rollingCancel != nil
	state.mut.RUnlock()
	if registered {
		t.Fatal("rolling cancellation callback was not cleared")
	}
	if t.Context().Err() != nil {
		t.Fatal("file failure canceled the parent folder context")
	}

	// The actual finisher must not publish the failed file as a local update.
	finish := make(chan *sharedPullerState, 1)
	if state.releaseProducer() {
		t.Fatal("Finisher elected while tail ticket is owned")
	}
	if state.completeTicket(t.Context(), tailTicket, pullResult{}) {
		finish <- state.sharedPullerState
	}
	if len(finish) != 1 {
		t.Fatal("Last ticket did not elect finisher")
	}
	close(finish)
	updates := make(chan dbUpdateJob, 1)
	f.finisherRoutine(t.Context(), finish, updates, make(chan string, 1))
	if len(updates) != 0 {
		t.Fatal("failed file was published")
	}
	fd, err := f.Filesystem().Open(old.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	data, err := io.ReadAll(fd)
	if err != nil || !bytes.Equal(data, oldData) {
		t.Fatalf("previous file was modified: %v", err)
	}
}

func TestRollingFinderAlreadyFailed(t *testing.T) {
	var state sharedPullerState
	state.fail(errors.New("failure before search registration"))
	ctx, cancel := state.rollingSearchContext(t.Context())
	defer cancel()
	if ctx.Err() == nil {
		t.Fatal("already failed file did not cancel new search")
	}
}

func TestPreferredRollingCandidate(t *testing.T) {
	const w = 16
	for _, tc := range []struct {
		name    string
		prev    rollingPrevious
		target  protocol.BlockInfo
		offsets []int64
		end     int64
		want    int
	}{
		{"positive", rollingPrevious{true, 25, 16, w}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{0, 9, 41, 50}, 100, 2},
		{"negative", rollingPrevious{true, 5, 32, w}, protocol.BlockInfo{Offset: 48, Size: w}, []int64{0, 21}, 100, 1},
		{"same", rollingPrevious{true, 16, 16, w}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{32}, 100, 0},
		{"gap", rollingPrevious{true, 25, 16, w}, protocol.BlockInfo{Offset: 48, Size: w}, []int64{41}, 100, -1},
		{"tail", rollingPrevious{true, 25, 16, w}, protocol.BlockInfo{Offset: 32, Size: 7}, []int64{41}, 100, -1},
		{"not retained", rollingPrevious{true, 25, 16, w}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{40}, 100, -1},
		{"prefix end", rollingPrevious{true, 25, 16, w}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{41}, 56, -1},
		{"overflow", rollingPrevious{true, 25, math.MaxInt64 - 1, w}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{41}, 100, -1},
		{"no previous", rollingPrevious{}, protocol.BlockInfo{Offset: 32, Size: w}, []int64{41}, 100, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := preferredRollingCandidate(tc.prev, tc.target, tc.offsets, tc.end, w); got != tc.want {
				t.Fatalf("Preferred index %d, want %d", got, tc.want)
			}
		})
	}
}

func TestRollingCandidateOrder(t *testing.T) {
	offsets := []int64{5, 10, 15, 20}
	for preferred := -1; preferred < len(offsets); preferred++ {
		var got []int64
		for rank := range offsets {
			got = append(got, offsets[candidateIndex(rank, preferred)])
		}
		want := slices.Clone(offsets)
		if preferred >= 0 {
			want = append([]int64{offsets[preferred]}, slices.Delete(want, preferred, preferred+1)...)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Preferred %d: got %v, want %v", preferred, got, want)
		}
	}
	if !slices.Equal(offsets, []int64{5, 10, 15, 20}) {
		t.Fatal("Finder offsets mutated")
	}
}

func TestRollingFinderGenerationAfterScan(t *testing.T) {
	const size = protocol.MinBlockSize
	for _, mode := range []string{"global-version", "global-delete", "global-type", "local-version", "weak-only", "source-growth", "source-shrink", "source-missing"} {
		t.Run(mode, func(t *testing.T) {
			payload := make([]byte, 8*size)
			rand.New(rand.NewSource(44)).Read(payload)
			oldData := append([]byte("shift"), payload...)
			oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), size, int64(len(oldData)), nil)
			must(t, err)
			old := protocol.FileInfo{Name: "generation.bin", Size: int64(len(oldData)), RawBlockSize: size, Blocks: oldBlocks, Version: protocol.Vector{}.Update(myID.Short())}
			old.BlocksHash = protocol.BlocksHash(old.Blocks)
			_, f := setupSendReceiveFolder(t, old)
			f.WeakHashMinSizeMiB = 1
			f.blockPullReorderer = inOrderBlockPullReorderer{}
			writeFile(t, f.Filesystem(), old.Name, oldData)
			target := old
			target.Version = old.Version.Copy().Update(device1.Short())
			target.Size = int64(len(payload))
			target.Blocks, err = scanner.Blocks(t.Context(), bytes.NewReader(payload), size, target.Size, nil)
			must(t, err)
			for i := range target.Blocks {
				b := &target.Blocks[i]
				b.WeakHash = adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
			}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			must(t, f.db.Update(f.folderID, device1, []protocol.FileInfo{target}))
			target, ok, err := f.db.GetGlobalFile(f.folderID, target.Name)
			must(t, err)
			if !ok {
				t.Fatal("missing global fixture")
			}
			in := make(chan copyBlocksState, 1)
			must(t, f.handleFileWithGenerationCheck(t.Context(), target, in, true))
			state := <-in
			defer cleanupSharedPullerState(state.sharedPullerState)
			must(t, f.revalidateRolling(t.Context(), state.sharedPullerState))
			physical := true
			switch mode {
			case "source-growth":
				writeFile(t, f.Filesystem(), old.Name, append(oldData, 1))
			case "source-shrink":
				writeFile(t, f.Filesystem(), old.Name, oldData[:len(oldData)-1])
			case "source-missing":
				must(t, f.Filesystem().Remove(old.Name))
			default:
				physical = false
			}
			reads := 0
			scanReads := (len(oldData) + 65535) / 65536
			ffs := rollingFailFilesystem{
				Filesystem: f.Filesystem(),
				name:       old.Name,
				onRead: func() {
					reads++
					if reads != scanReads {
						return
					}
					changed := target
					device := device1
					switch mode {
					case "global-version":
						changed.Version = changed.Version.Copy().Update(device1.Short())
					case "global-delete", "global-type":
						changed.Version = changed.Version.Copy().Update(device1.Short())
						changed.Deleted = mode == "global-delete"
						if mode == "global-type" {
							changed.Type = protocol.FileInfoTypeDirectory
						}
						changed.Size = 0
						changed.Blocks = nil
						changed.BlocksHash = nil
					case "local-version":
						changed = state.curFile
						changed.Version = changed.Version.Copy().Update(myID.Short())
						device = protocol.LocalDeviceID
					case "weak-only":
						changed.Blocks = slices.Clone(changed.Blocks)
						changed.Blocks[0].WeakHash++
					default:
						t.Fatal("unexpected scan of modified physical source")
					}
					// Vector.Update may mutate its receiver's counter slice.
					// Prove the mutation is visible to the real reader and
					// did not also mutate the attempt's saved generation.
					must(t, f.db.Update(f.folderID, device, []protocol.FileInfo{changed}))
					if mode != "weak-only" {
						err := checkPullGeneration(t.Context(), f.db, f.folderID, state.file, state.curFile, state.hasCurFile)
						if !errors.Is(err, errPullGenerationChanged) {
							t.Fatalf("fixture did not change generation: %v", err)
						}
					}
				},
			}
			remaining := f.copyShiftedBlocks(t.Context(), state, state.blocks, ffs)
			if mode == "weak-only" {
				if state.failed() != nil || len(remaining) != 0 || state.Progress().BytesDone != target.Size {
					t.Fatalf("weak-only update blocked valid search: remaining=%d err=%v", len(remaining), state.failed())
				}
				return
			}
			want := errPullGenerationChanged
			wantReads := scanReads
			if physical {
				want = errRollingBasisModified
				wantReads = 0
			}
			if !errors.Is(state.failed(), want) || reads != wantReads || len(remaining) != len(target.Blocks) || state.Progress().BytesDone != 0 {
				t.Fatalf("reads=%d want=%d remaining=%d progress=%+v err=%v", reads, wantReads, len(remaining), state.Progress(), state.failed())
			}
			if !state.releaseProducer() {
				t.Fatal("failed search retained ownership")
			}
			finish := make(chan *sharedPullerState, 1)
			finish <- state.sharedPullerState
			close(finish)
			updates := make(chan dbUpdateJob, 1)
			scans := make(chan string, 1)
			f.finisherRoutine(t.Context(), finish, updates, scans)
			if len(updates) != 0 {
				t.Fatal("obsolete attempt published local index")
			}
			if physical {
				select {
				case name := <-scans:
					if name != old.Name {
						t.Fatal("wrong scan path")
					}
				default:
					t.Fatal("modified physical basis did not schedule a scan")
				}
			} else {
				select {
				case <-f.pullScheduled:
				default:
					t.Fatal("obsolete attempt did not schedule a pull")
				}
			}
		})
	}
}
