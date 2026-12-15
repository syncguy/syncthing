// Copyright (C) 2018 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package semaphore

import (
	"context"
	"sync"
)

type Semaphore struct {
	max       int
	available int
	used      int // actual granted amount, including debt after a capacity decrease
	mut       sync.Mutex
	cond      *sync.Cond
}

func New(max int) *Semaphore {
	if max < 0 {
		max = 0
	}
	s := Semaphore{
		max:       max,
		available: max,
	}
	s.cond = sync.NewCond(&s.mut)
	return &s
}

// TakeWithContext and Give are the fixed-capacity compatibility API.
// Callers whose capacity may change must use AcquireWithContext.
func (s *Semaphore) TakeWithContext(ctx context.Context, size int) error {
	_, err := s.takeCancelable(ctx, size, false)
	return err
}

func (s *Semaphore) Take(size int) {
	_, _ = s.takeInner(context.Background(), size, false)
}

// AcquireWithContext returns a release function for the actual grant.
// Call it exactly once, even if the capacity changes before release.
func (s *Semaphore) AcquireWithContext(ctx context.Context, size int) (func(), error) {
	return s.acquire(ctx, size, false)
}

// AcquireFullWithContext accounts for the entire outstanding allocation,
// even when admission is unlimited or an individual request exceeds capacity.
// Such an oversized request can enter an otherwise idle limited semaphore.
// Retaining the full debt prevents a later resize from forgetting live bytes.
func (s *Semaphore) AcquireFullWithContext(ctx context.Context, size int) (func(), error) {
	return s.acquire(ctx, size, true)
}

func (s *Semaphore) acquire(ctx context.Context, size int, full bool) (func(), error) {
	granted, err := s.takeCancelable(ctx, size, full)
	if err != nil {
		return nil, err
	}
	return func() { s.Give(granted) }, nil
}

func (s *Semaphore) takeCancelable(ctx context.Context, size int, full bool) (int, error) {
	// Synchronize the cancellation notification with the condition check and
	// Wait so a broadcast cannot be lost just before the waiter registers.
	stop := context.AfterFunc(ctx, func() {
		s.mut.Lock()
		s.cond.Broadcast()
		s.mut.Unlock()
	})
	defer stop()
	return s.takeInner(ctx, size, full)
}

func (s *Semaphore) takeInner(ctx context.Context, size int, full bool) (int, error) {
	s.mut.Lock()
	defer s.mut.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		// Recompute from the original request after every capacity change.
		granted := min(max(size, 0), s.max)
		if granted <= s.available {
			if full {
				granted = max(size, 0)
			}
			s.used += granted
			s.available = max(0, s.max-s.used)
			return granted, nil
		}
		s.cond.Wait()
	}
}

func (s *Semaphore) Give(size int) {
	s.mut.Lock()
	s.used -= min(max(size, 0), s.used)
	s.available = max(0, s.max-s.used)
	s.cond.Broadcast()
	s.mut.Unlock()
}

func (s *Semaphore) SetCapacity(capacity int) {
	s.mut.Lock()
	s.max = max(0, capacity)
	s.available = max(0, s.max-s.used)
	s.cond.Broadcast()
	s.mut.Unlock()
}

func (s *Semaphore) Available() int {
	s.mut.Lock()
	defer s.mut.Unlock()
	return s.available
}

// MultiSemaphore combines semaphores, making sure to always take and give in
// the same order (reversed for give). A semaphore may be nil, in which case it
// is skipped.
type MultiSemaphore []*Semaphore

func (s MultiSemaphore) TakeWithContext(ctx context.Context, size int) error {
	_, err := s.AcquireWithContext(ctx, size)
	return err
}

// AcquireWithContext retains exact grants and rolls back a partially
// acquired prefix on cancellation, in reverse acquisition order.
func (s MultiSemaphore) AcquireWithContext(ctx context.Context, size int) (func(), error) {
	return s.acquire(ctx, size, false)
}

// AcquireFullWithContext applies full allocation accounting to all limiters.
func (s MultiSemaphore) AcquireFullWithContext(ctx context.Context, size int) (func(), error) {
	return s.acquire(ctx, size, true)
}

func (s MultiSemaphore) acquire(ctx context.Context, size int, full bool) (func(), error) {
	releases := make([]func(), 0, len(s))
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}
	for _, limiter := range s {
		if limiter != nil {
			give, err := limiter.acquire(ctx, size, full)
			if err != nil {
				release()
				return nil, err
			}
			releases = append(releases, give)
		}
	}
	return release, nil
}

func (s MultiSemaphore) Take(size int) {
	for _, limiter := range s {
		if limiter != nil {
			limiter.Take(size)
		}
	}
}

func (s MultiSemaphore) Give(size int) {
	for i := range s {
		limiter := s[len(s)-1-i]
		if limiter != nil {
			limiter.Give(size)
		}
	}
}
