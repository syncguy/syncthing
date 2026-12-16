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
)

func TestRollingFinderPipelineCapacity(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100)
	if a == nil || p.admitLocked(100) != nil {
		t.Fatal("preparation must be exclusive")
	}
	p.mu.Unlock()
	a.accepted(40)
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(200)
	if b == nil || p.admitLocked(100) != nil {
		t.Fatal("second file should be admitted, third must wait")
	}
	p.mu.Unlock()
	if b.otherRemaining() != 60 {
		t.Fatal("wrong outstanding space reservation")
	}
	b.releasePreparation()
	p.mu.Lock()
	if p.admitLocked(100) != nil {
		t.Fatal("third file admitted while two remain active")
	}
	p.mu.Unlock()
	a.close()
	p.mu.Lock()
	c := p.admitLocked(100)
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
	a := p.admitLocked(100)
	p.mu.Unlock()
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(100)
	p.mu.Unlock()
	defer a.close()
	defer b.close()
	unlock, err := a.lockIO(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		release, err := b.lockIO(ctx)
		if err == nil {
			release()
		}
		result <- err
	}()
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("waiting mutation ignored cancellation", err)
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
		a := p.admitLocked(100)
		p.mu.Unlock()
		defer a.close()
		// A delayed preparation must keep the admission slot, even
		// after the legacy network drain timeout.
		preparation, err := a.lockIO(t.Context())
		must(t, err)
		time.Sleep(rollingDrainTimeout + time.Second)
		p.mu.Lock()
		blocked := p.admitLocked(100) == nil
		p.mu.Unlock()
		if !blocked {
			t.Fatal("another image admitted during slow preparation")
		}
		preparation()
		a.releasePreparation()
		p.mu.Lock()
		b := p.admitLocked(100)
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
		cancelA() // Must not release the disk permit of a started write.
		time.Sleep(rollingDrainTimeout + time.Second)
		synctest.Wait()
		if fdB.calls != 0 || len(doneA) != 0 || len(doneB) != 0 {
			t.Fatal("started mutation was interrupted or overlapped")
		}
		p.mu.Lock()
		blocked = p.admitLocked(100) == nil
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
