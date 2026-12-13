// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package semaphore

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

// waitObservedLocker signals when Cond.Wait has registered its waiter, before
// releasing the semaphore mutex. Only the waiting goroutine uses this locker.
type waitObservedLocker struct {
	*sync.Mutex
	waiting chan struct{}
	once    sync.Once
}

func (l *waitObservedLocker) Unlock() {
	l.once.Do(func() { close(l.waiting) })
	l.Mutex.Unlock()
}

func TestTakeWithContextCancellation(t *testing.T) {
	for _, capacity := range []int{0, 1} {
		s := New(capacity)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := s.TakeWithContext(ctx, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("capacity %d: got %v, want cancellation", capacity, err)
		}
		if got := s.Available(); got != capacity {
			t.Fatalf("capacity changed on cancellation: %d", got)
		}
	}
}

func TestTakeWithContextCancelWaiting(t *testing.T) {
	s := New(1)
	s.Take(1)
	waiting := make(chan struct{})
	s.cond = sync.NewCond(&waitObservedLocker{Mutex: &s.mut, waiting: waiting})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.TakeWithContext(ctx, 1) }()
	select {
	case <-waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not reach Cond.Wait")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled waiter did not exit")
	}
	if s.Available() != 0 {
		t.Fatal("cancelled waiter changed available capacity")
	}
	s.Give(1)
	if s.Available() != 1 {
		t.Fatal("capacity was not restored")
	}
}

func TestTakeWithContextCancelBeforeWait(t *testing.T) {
	// Stress the interval between entering TakeWithContext and Cond.Wait.
	// Holding mut prevents the waiter from registering while cancellation runs.
	for i := 0; i < 32; i++ {
		s := New(1)
		s.Take(1)
		s.mut.Lock()
		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			close(started)
			result <- s.TakeWithContext(ctx, 1)
		}()
		<-started
		for j := 0; j < 16; j++ {
			runtime.Gosched()
		}
		cancel()
		for j := 0; j < 16; j++ {
			runtime.Gosched()
		}
		s.mut.Unlock()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iteration %d: got %v, want cancellation", i, err)
			}
		case <-time.After(2 * time.Second):
			// Unblock a broken implementation for clean test teardown.
			s.Give(1)
			t.Fatalf("iteration %d: lost cancellation wakeup", i)
		}
		if s.Available() != 0 {
			t.Fatal("cancelled waiter acquired capacity")
		}
		s.Give(1)
		if s.Available() != 1 {
			t.Fatal("capacity was not restored")
		}
	}
}

func TestTakeWithContextCapacityChange(t *testing.T) {
	s := New(1)
	s.Take(1)
	waiting := make(chan struct{})
	s.cond = sync.NewCond(&waitObservedLocker{Mutex: &s.mut, waiting: waiting})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- s.TakeWithContext(ctx, 1) }()
	select {
	case <-waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not reach Cond.Wait")
	}
	s.SetCapacity(2)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("capacity change did not wake waiter")
	}
	if s.Available() != 0 {
		t.Fatal("unexpected available capacity")
	}
	s.Give(2)
	if s.Available() != 2 {
		t.Fatal("capacity was not restored")
	}
}
