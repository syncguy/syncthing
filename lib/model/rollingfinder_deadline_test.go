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
	"log/slog"
	"math/rand"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/semaphore"
)

type rollingDeadlineFile struct {
	fs.File
	entered, proceed chan struct{}
	calls            int
}

func (f *rollingDeadlineFile) WriteAt(p []byte, off int64) (int, error) {
	f.calls++
	if f.entered != nil {
		close(f.entered)
		<-f.proceed
	}
	if f.File != nil {
		return f.File.WriteAt(p, off)
	}
	return len(p), nil
}

type rollingWriteResult struct {
	started bool
	wait    time.Duration
	err     error
}

func rollingWriteAsync(ctx context.Context, f *sendReceiveFolder, dst *lockedWriterAt) <-chan rollingWriteResult {
	done := make(chan rollingWriteResult, 1)
	go func() {
		started, wait, _, err := f.writeRollingBlock(ctx, dst, []byte("data"), 0)
		done <- rollingWriteResult{started, wait, err}
	}()
	return done
}

// A deadline can expire before its cancellation callback is scheduled.
type rollingClockContext struct {
	context.Context
	expired atomic.Bool
}

func (c *rollingClockContext) Deadline() (time.Time, bool) {
	if c.expired.Load() {
		return time.Now().Add(-time.Second), true
	}
	return time.Now().Add(time.Hour), true
}

func TestRollingFinderWriteDeadline(t *testing.T) {
	t.Run("limiter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &sendReceiveFolder{writeLimiter: semaphore.New(1)}
			f.writeLimiter.Take(1)
			fd := &rollingDeadlineFile{}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			done := rollingWriteAsync(ctx, f, &lockedWriterAt{fd: fd})
			synctest.Wait()
			time.Sleep(time.Second)
			res := <-done
			if res.started || !errors.Is(res.err, context.DeadlineExceeded) || res.wait < time.Second || fd.calls != 0 || f.writeLimiter.Available() != 0 {
				t.Fatalf("deadline acquired or leaked I/O: %+v, calls=%d", res, fd.calls)
			}
			f.writeLimiter.Give(1)
			if f.writeLimiter.Available() != 1 {
				t.Fatal("limiter token lost")
			}
		})
	})
	t.Run("writer-lock", func(t *testing.T) {
		f := &sendReceiveFolder{writeLimiter: semaphore.New(1)}
		fd := &rollingDeadlineFile{}
		dst := &lockedWriterAt{fd: fd}
		ctx := &rollingClockContext{Context: t.Context()}
		dst.mut.Lock()
		done := rollingWriteAsync(ctx, f, dst)
		until := time.Now().Add(5 * time.Second)
		for f.writeLimiter.Available() != 0 && time.Now().Before(until) {
			runtime.Gosched()
		}
		acquired := f.writeLimiter.Available() == 0
		ctx.expired.Store(true)
		dst.mut.Unlock()
		res := <-done
		if !acquired || res.started || !errors.Is(res.err, context.DeadlineExceeded) || fd.calls != 0 || f.writeLimiter.Available() != 1 {
			t.Fatalf("write admitted after deadline at writer: %+v, calls=%d", res, fd.calls)
		}
	})
	t.Run("started-write", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &sendReceiveFolder{writeLimiter: semaphore.New(1)}
			fd := &rollingDeadlineFile{entered: make(chan struct{}), proceed: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			done := rollingWriteAsync(ctx, f, &lockedWriterAt{fd: fd})
			<-fd.entered
			// Wait for the deadline callback itself, not a competing
			// timer scheduled at the same virtual instant.
			<-ctx.Done()
			expired := ctx.Err() == context.DeadlineExceeded
			close(fd.proceed)
			res := <-done
			if !expired {
				t.Fatal("deadline did not expire during write")
			}
			if !res.started || res.err != nil || fd.calls != 1 || f.writeLimiter.Available() != 1 {
				t.Fatalf("started write not completed: %+v", res)
			}
		})
	})
}

func rollingDeadlineFixture(t *testing.T) (*sendReceiveFolder, copyBlocksState) {
	t.Helper()
	const width = protocol.MinBlockSize
	payload := make([]byte, 8*width)
	rand.New(rand.NewSource(42)).Read(payload)
	oldData := append([]byte("shift"), payload...)
	oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), width, int64(len(oldData)), nil)
	must(t, err)
	old := protocol.FileInfo{Name: "deadline.bin", Size: int64(len(oldData)), RawBlockSize: width, Blocks: oldBlocks}
	old.BlocksHash = protocol.BlocksHash(old.Blocks)
	m, f := setupSendReceiveFolder(t, old)
	t.Cleanup(m.evCancel)
	f.WeakHashMinSizeMiB = 1
	f.blockPullReorderer = inOrderBlockPullReorderer{}
	writeFile(t, f.Filesystem(), old.Name, oldData)
	target := old
	target.Size = int64(len(payload))
	target.Blocks, err = scanner.Blocks(t.Context(), bytes.NewReader(payload), width, target.Size, nil)
	must(t, err)
	for i := range target.Blocks {
		b := &target.Blocks[i]
		b.WeakHash = adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
	}
	target.BlocksHash = protocol.BlocksHash(target.Blocks)
	in := make(chan copyBlocksState, 1)
	must(t, f.handleFile(t.Context(), target, in))
	state := <-in
	t.Cleanup(func() { cleanupSharedPullerState(state.sharedPullerState) })
	return f, state
}

type rollingOutcomeHandler struct {
	slog.Handler
	records chan slog.Record
}

func (h rollingOutcomeHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "Rolling Adler-32 outcome" || r.Message == "stage9 flush" {
		h.records <- r.Clone()
	}
	return h.Handler.Handle(ctx, r)
}

func TestRollingFinderDeadlineRemainder(t *testing.T) {
	for _, started := range []bool{false, true} {
		name := "waiting"
		if started {
			name = "started"
		}
		t.Run(name, func(t *testing.T) {
			f, state := rollingDeadlineFixture(t)
			dst, err := state.tempFile()
			must(t, err)
			// Drain previous diagnostics before observing this attempt. The
			// handler is consumed outside the virtual-time bubble.
			records := make(chan slog.Record, 4)
			f.sl = slog.New(rollingOutcomeHandler{Handler: slog.NewTextHandler(io.Discard, nil), records: records})
			select {
			case rollingLogs <- rollingLogRecord{logger: f.sl, message: "stage9 flush"}:
			case <-time.After(5 * time.Second):
				t.Fatal("diagnostic queue did not drain")
			}
			select {
			case <-records:
			case <-time.After(5 * time.Second):
				t.Fatal("diagnostic flush not processed")
			}
			state.stopFileContext()
			want := 0
			if started {
				want = 1
			}
			synctest.Test(t, func(t *testing.T) {
				state.bindFileContext(t.Context(), state.attemptID)
				defer state.stopFileContext()
				f.writeLimiter = semaphore.New(1)
				fd := &rollingDeadlineFile{File: dst.fd}
				dst.fd = fd
				if started {
					fd.entered, fd.proceed = make(chan struct{}), make(chan struct{})
				} else {
					f.writeLimiter.Take(1)
				}
				// Shorten only the test deadline via the coordinator clock.
				// The production budget stays exactly one hour.
				c := newRollingCoordinator(func() time.Time { return time.Now().Add(-rollingDuration + time.Second) })
				iter := &rollingIteration{coord: c}
				pulls := make(chan pullBlockState)
				out := make(chan *sharedPullerState, 1)
				if !f.offerRolling(t.Context(), iter, state, state.blocks, pulls, out) {
					t.Fatal("Finder was not granted")
				}
				if started {
					<-fd.entered
				} else {
					synctest.Wait()
				}
				time.Sleep(time.Second + time.Nanosecond)
				if started {
					synctest.Wait()
					close(fd.proceed)
				}
				synctest.Wait()
				c.mu.Lock()
				active := c.active
				c.mu.Unlock()
				if active != nil {
					t.Fatal("search retained slot during network return")
				}
				// Deliberately block network return beyond the old drain timeout.
				time.Sleep(21 * time.Second)
				for i := want; i < 8; i++ {
					ticket := <-pulls
					if ticket.index != i || ticket.block.Offset != int64(i)*protocol.MinBlockSize {
						t.Fatalf("wrong returned network position: %d offset=%d", ticket.index, ticket.block.Offset)
					}
				}
				iter.sealAndWait()
				if !started {
					f.writeLimiter.Give(1)
				}
				if state.failed() != nil || fd.calls != want || len(out) != 0 || f.writeLimiter.Available() != 1 {
					t.Fatalf("error=%v writes=%d premature finish=%d", state.failed(), fd.calls, len(out))
				}
				state.mut.RLock()
				owners := state.netOwners
				state.mut.RUnlock()
				if owners != 8-want {
					t.Fatalf("network owns %d positions, want %d", owners, 8-want)
				}
			})
			state.fileCtx, state.fileCancel = nil, nil
			select {
			case record := <-records:
				fields := make(map[string]slog.Value)
				record.Attrs(func(a slog.Attr) bool {
					fields[a.Key] = a.Value
					return true
				})
				if record.Message != "Rolling Adler-32 outcome" || fields["reason"].String() != "deadline" ||
					fields["grantMs"].Int64() != 1000 || fields["returnMs"].Int64() != 21000 ||
					fields["waitMs"].Int64() != 0 || fields["drainMs"].Int64() != 0 ||
					fields["unmatched"].Int64() != int64(8-want) || fields["dispatched"].Int64() != int64(8-want) ||
					fields["discarded"].Int64() != 0 || fields["dispatchedBytes"].Int64() != int64(8-want)*protocol.MinBlockSize ||
					fields["remainderBytes"].Int64() != int64(8-want)*protocol.MinBlockSize {
					t.Fatalf("wrong measured network return: %v", fields)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("missing outcome record")
			}
		})
	}
}

type blockedRollingHandler struct {
	slog.Handler
	entered, release chan struct{}
}

func (h blockedRollingHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "stage9 barrier" {
		close(h.entered)
		<-h.release
	}
	return h.Handler.Handle(ctx, r)
}

func TestRollingFinderBlockedDiagnostic(t *testing.T) {
	f, state := rollingDeadlineFixture(t)
	handler := blockedRollingHandler{
		Handler: slog.NewTextHandler(io.Discard, nil),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer close(handler.release)
	logger := slog.New(handler)
	select {
	case rollingLogs <- rollingLogRecord{logger: logger, message: "stage9 barrier"}:
	case <-time.After(5 * time.Second):
		t.Fatal("cannot enqueue diagnostic barrier")
	}
	select {
	case <-handler.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("diagnostic barrier not reached")
	}
	for i := 0; i < rollingLogCapacity; i++ {
		queueRollingLog(logger, "bounded filler")
	}
	if len(rollingLogs) != rollingLogCapacity {
		t.Fatal("diagnostic queue not saturated")
	}
	c := newRollingCoordinator(time.Now)
	iter := &rollingIteration{coord: c}
	t.Cleanup(iter.sealAndWait)
	grant := &rollingGrant{}
	c.active = grant
	next, owner := newRollingTestProducer(t, iter, "other-folder", 0)
	c.publish(next)
	done := make(chan []protocol.BlockInfo, 1)
	go func() {
		done <- f.copyShiftedBlocksWithRelease(t.Context(), state, state.blocks, f.Filesystem(), func() { c.release(grant) }, nil)
	}()
	select {
	case rem := <-done:
		if len(rem) != 0 || state.failed() != nil {
			t.Fatalf("unexpected remainder %d: %v", len(rem), state.failed())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Finder retained by blocked log sink")
	}
	waitRollingTestGrant(t, owner, 0)
}

func TestRollingFinderHeartbeat(t *testing.T) {
	now := time.Now()
	calls := 0
	h := rollingHeartbeat{
		now:  func() time.Time { return now },
		last: now,
		emit: func(bytes, delta int64, elapsed time.Duration) {
			calls++
			if bytes != int64(calls)*120 || delta != 120 || elapsed != time.Minute {
				t.Fatalf("heartbeat %d: bytes=%d delta=%d elapsed=%v", calls, bytes, delta, elapsed)
			}
		},
	}
	for i := 0; i < 120; i++ {
		now = now.Add(time.Second)
		h.read(2)
		if calls != (i+1)/60 {
			t.Fatalf("heartbeat cadence after %d reads: %d", i+1, calls)
		}
	}
	now = now.Add(time.Hour)
	h.read(0)
	if calls != 2 {
		t.Fatal("idle heartbeat emitted")
	}
}
