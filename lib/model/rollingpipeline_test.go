// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestRollingFinderPipelineCapacity(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100, 2)
	if a == nil || p.admitLocked(100, 2) != nil {
		t.Fatal("preparation must be exclusive")
	}
	p.mu.Unlock()
	a.accepted(40)
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(200, 2)
	if b == nil || p.admitLocked(100, 2) != nil {
		t.Fatal("second file should be admitted, third must wait")
	}
	p.mu.Unlock()
	if b.otherRemaining() != 60 {
		t.Fatal("wrong outstanding space reservation")
	}
	b.releasePreparation()
	p.mu.Lock()
	if p.admitLocked(100, 2) != nil {
		t.Fatal("third file admitted while two remain active")
	}
	p.mu.Unlock()
	a.close()
	p.mu.Lock()
	c := p.admitLocked(100, 2)
	p.mu.Unlock()
	if c == nil {
		t.Fatal("closed image did not release its capacity")
	}
	b.close()
	c.close()
}

func TestRollingFinderPipelineWriteCancellation(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100, 2)
	p.mu.Unlock()
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(100, 2)
	p.mu.Unlock()
	defer a.close()
	defer b.close()
	unlock, err := a.lockIO(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := make(chan error, 1)
	go func() {
		release, err := b.lockIO(ctx)
		if err == nil {
			release()
		}
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("canceled mutation admitted", err)
		}
	case <-time.After(time.Second):
		t.Fatal("mutation wait stuck")
	}
	unlock()
	release, err := b.lockIO(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestRollingFinderPipelineQueueBypass(t *testing.T) {
	q := newJobQueue()
	q.Push("image", 100, time.Now())
	q.Push("small", 1, time.Now())
	entry, ok, queued := q.popForPullMatching(func(e jobQueueEntry) bool { return e.size < 100 })
	if !ok || !queued || entry.name != "small" || q.lenQueued() != 1 {
		t.Fatal("ordinary file could not bypass an unadmitted image")
	}
	entry, ok = q.popForPull()
	if !ok || entry.name != "image" {
		t.Fatal("waiting image was lost")
	}
}

func TestRollingFinderPipelineLongMutation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newRollingPipeline()
		p.mu.Lock()
		a := p.admitLocked(100, 2)
		p.mu.Unlock()
		defer a.close()
		// A delayed preparation must keep the admission slot, even
		// after the legacy network drain timeout.
		preparation, err := a.lockIO(t.Context())
		must(t, err)
		time.Sleep(rollingDrainTimeout + time.Second)
		p.mu.Lock()
		blocked := p.admitLocked(100, 2) == nil
		p.mu.Unlock()
		if !blocked {
			t.Fatal("another image admitted during slow preparation")
		}
		preparation()
		a.releasePreparation()
		p.mu.Lock()
		b := p.admitLocked(100, 2)
		p.mu.Unlock()
		if b == nil {
			t.Fatal("second image denied after preparation")
		}
		defer b.close()

		fdA := &rollingDeadlineFile{entered: make(chan struct{}), proceed: make(chan struct{})}
		defer func() {
			select {
			case <-fdA.proceed:
			default:
				close(fdA.proceed)
			}
		}()
		fdB := &rollingDeadlineFile{}
		ctxA, cancelA := context.WithCancel(t.Context())
		defer cancelA()
		writerA := &lockedWriterAt{fd: fdA, lease: a, ctx: ctxA}
		writerB := &lockedWriterAt{fd: fdB, lease: b, ctx: t.Context()}
		doneA, doneB := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := writerA.WriteAt([]byte("A"), 0)
			doneA <- err
		}()
		<-fdA.entered
		go func() {
			_, err := writerB.WriteAt([]byte("B"), 0)
			doneB <- err
		}()
		cancelA() // A started operation retains its active-file lease.
		time.Sleep(rollingDrainTimeout + time.Second)
		synctest.Wait()
		if fdB.calls != 1 || len(doneA) != 0 || len(doneB) != 1 {
			t.Fatal("independent write blocked, or started mutation interrupted")
		}
		p.mu.Lock()
		blocked = p.admitLocked(100, 2) == nil
		p.mu.Unlock()
		if !blocked {
			t.Fatal("third image admitted while started write is still blocked")
		}
		close(fdA.proceed)
		must(t, <-doneA)
		must(t, <-doneB)
		if fdA.calls != 1 || fdB.calls != 1 {
			t.Fatal("mutation did not complete exactly once")
		}
	})
}

func TestRollingFinderPipelineConfiguredLimits(t *testing.T) {
	for _, limit := range []int{0, 1, 2, 3} {
		p := newRollingPipeline()
		p.mu.Lock()
		var leases []*rollingFileLease
		for i := range 5 {
			l := p.admitLocked(100, limit)
			if limit > 0 && i >= limit {
				if l != nil {
					t.Fatalf("limit %d exceeded", limit)
				}
				break
			}
			if l == nil {
				t.Fatalf("limit %d blocked at %d", limit, i)
			}
			leases = append(leases, l)
			p.mu.Unlock()
			l.releasePreparation()
			p.mu.Lock()
		}
		p.mu.Unlock()
		for _, l := range leases {
			l.close()
		}
	}
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100, 0)
	p.mu.Unlock()
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(100, 0)
	p.mu.Unlock()
	b.releasePreparation()
	p.mu.Lock()
	if p.admitLocked(100, 2) != nil {
		t.Fatal("lowered limit not enforced")
	}
	c := p.admitLocked(100, 0)
	p.mu.Unlock()
	if c == nil {
		t.Fatal("restoring zero did not permit third image")
	}
	a.close()
	b.close()
	c.close()
}

func TestRollingFinderPipelineWaitingFolder(t *testing.T) {
	p := newRollingPipeline()
	a, b := new(sendReceiveFolder), new(sendReceiveFolder)
	p.mu.Lock()
	first := p.admitFolderLocked(a, 100, 0)
	delete(p.waiting, a)
	if p.admitFolderLocked(b, 100, 0) != nil {
		t.Fatal("preparation not exclusive")
	}
	p.mu.Unlock()
	first.releasePreparation()
	p.mu.Lock()
	if p.admitFolderLocked(a, 100, 0) != nil {
		t.Fatal("younger folder overtook oldest waiting folder")
	}
	second := p.admitFolderLocked(b, 100, 0)
	p.mu.Unlock()
	if second == nil {
		t.Fatal("oldest folder was starved")
	}
	first.close()
	second.close()
}

func TestRollingFinderRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := rollingRequestContext(t.Context(), true)
		defer cancel()
		time.Sleep(rollingRequestTimeout)
		<-ctx.Done()
		err := rollingRequestError(t.Context(), ctx, ctx.Err())
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("peer deadline must be a retryable pull error", err)
		}
		parent, stop := context.WithCancel(t.Context())
		child, finish := rollingRequestContext(parent, true)
		stop()
		defer finish()
		<-child.Done()
		if !errors.Is(rollingRequestError(parent, child, child.Err()), context.Canceled) {
			t.Fatal("folder cancellation lost")
		}
	})
}

type rollingUsageFS struct {
	fs.Filesystem
	usage fs.Usage
	err   error
}

func (f rollingUsageFS) Usage(string) (fs.Usage, error) {
	return f.usage, f.err
}

func TestRollingFinderUnknownAndReservedSpace(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100, 0)
	p.mu.Unlock()
	a.releasePreparation()
	a.accepted(40)
	p.mu.Lock()
	b := p.admitLocked(100, 0)
	p.mu.Unlock()
	defer a.close()
	defer b.close()
	f := &sendReceiveFolder{folder: &folder{mtimefs: rollingUsageFS{err: errors.New("unknown")}}}
	if f.checkRollingSpace(b, ".") == nil {
		t.Fatal("unknown capacity admitted")
	}
	f.mtimefs = rollingUsageFS{usage: fs.Usage{Free: 159, Total: 1000}}
	if f.checkRollingSpace(b, ".") == nil {
		t.Fatal("overcommitted outstanding bytes")
	}
	f.mtimefs = rollingUsageFS{usage: fs.Usage{Free: 160, Total: 1000}}
	if err := f.checkRollingSpace(b, "."); err != nil {
		t.Fatal(err)
	}
	a.setVolume("volume-a")
	b.setVolume("volume-b")
	if b.otherRemaining() != 0 {
		t.Fatal("different volume was charged twice")
	}
	a.setVolume("")
	if b.otherRemaining() != 60 {
		t.Fatal("unknown volume must reserve conservatively")
	}
}

func TestRollingFinderVolumeKey(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	if err := ffs.MkdirAll("nested", 0o755); err != nil {
		t.Fatal(err)
	}
	root, nested := rollingVolumeKey(ffs, "."), rollingVolumeKey(ffs, "nested")
	if root == "" || root != nested {
		t.Fatalf("native filesystem volume not identified: %q / %q", root, nested)
	}
	if rollingVolumeKey(ffs, "missing") != "" {
		t.Fatal("missing directory has a volume identity")
	}
}

func TestRollingFinderPipelineIndexReceipt(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	t.Cleanup(m.evCancel)
	for _, status := range []string{"committed", "commit_unconfirmed", "index_skipped"} {
		p := newRollingPipeline()
		p.mu.Lock()
		lease := p.admitLocked(100, 1)
		p.mu.Unlock()
		lease.accepted(100)
		lease.releasePreparation()
		receipt := &fileIndexReceipt{installed: time.Now(), rollingLease: lease}
		p.mu.Lock()
		next := p.admitLocked(100, 1)
		p.mu.Unlock()
		if next != nil {
			t.Fatal("installation released the active limit before index result")
		}
		f.resolveIndexReceipt(protocol.FileInfo{Name: "receipt.bin"}, receipt, status, nil)
		p.mu.Lock()
		next = p.admitLocked(100, 1)
		p.mu.Unlock()
		if next == nil {
			t.Fatalf("index result %s did not release the lease", status)
		}
		next.close()
	}
}
