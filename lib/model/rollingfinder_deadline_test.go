package model

import (
	"bytes"
	"context"
	"errors"
	"hash/adler32"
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
			time.Sleep(time.Second)
			if ctx.Err() != context.DeadlineExceeded {
				t.Fatal("deadline did not expire during write")
			}
			select {
			case <-done:
				t.Fatal("started write abandoned")
			default:
			}
			close(fd.proceed)
			res := <-done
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
			f.writeLimiter = semaphore.New(1)
			// Use a real filesystem and a barrier at the write boundary.
			// The deadline is short only in the test; production keeps one hour.
			synctest.Test(t, func(t *testing.T) {
				fd := &rollingDeadlineFile{File: dst.fd}
				dst.fd = fd
				if started {
					fd.entered, fd.proceed = make(chan struct{}), make(chan struct{})
				} else {
					f.writeLimiter = semaphore.New(1)
					f.writeLimiter.Take(1)
				}
				done := make(chan []protocol.BlockInfo, 1)
				var reason string
				go func() {
					done <- f.copyShiftedBlocksWithRelease(t.Context(), state, state.blocks, f.Filesystem(), nil, func(r string) { reason = r }, time.Now().Add(-rollingDuration+time.Second))
				}()
				if started {
					<-fd.entered
				} else {
					synctest.Wait()
				}
				time.Sleep(time.Second)
				if started {
					close(fd.proceed)
				}
				remaining := <-done
				want := 0
				if started {
					want = 1
				} else {
					f.writeLimiter.Give(1)
				}
				if reason != "deadline" || state.failed() != nil || fd.calls != want || len(remaining) != 8-want {
					t.Fatalf("reason=%s error=%v writes=%d remainder=%d", reason, state.failed(), fd.calls, len(remaining))
				}
				for i, block := range remaining {
					if block.Offset != int64(i+want)*protocol.MinBlockSize {
						t.Fatalf("wrong remainder offset %d", block.Offset)
					}
				}
			})
		})
	}
}
