// Copyright (C) 2018 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package semaphore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestZeroByteSemaphore(t *testing.T) {
	t.Parallel()

	// A semaphore with zero capacity is just a no-op.

	s := New(0)

	// None of these should block or panic
	s.Take(123)
	s.Take(456)
	s.Give(1 << 30)
}

func TestByteSemaphoreCapChangeUp(t *testing.T) {
	t.Parallel()

	// Waiting takes should unblock when the capacity increases

	s := New(100)

	s.Take(75)
	if s.available != 25 {
		t.Error("bad state after take")
	}

	gotit := make(chan struct{})
	go func() {
		s.Take(75)
		close(gotit)
	}()

	s.SetCapacity(155)
	<-gotit
	if s.available != 5 {
		t.Error("bad state after both takes")
	}
}

func TestByteSemaphoreCapChangeDown1(t *testing.T) {
	t.Parallel()

	// Things should make sense when capacity is adjusted down

	s := New(100)

	s.Take(75)
	if s.available != 25 {
		t.Error("bad state after take")
	}

	s.SetCapacity(90)
	if s.available != 15 {
		t.Error("bad state after adjust")
	}

	s.Give(75)
	if s.available != 90 {
		t.Error("bad state after give")
	}
}

func TestByteSemaphoreCapChangeDown2(t *testing.T) {
	t.Parallel()

	// Things should make sense when capacity is adjusted down, different case

	s := New(100)

	s.Take(75)
	if s.available != 25 {
		t.Error("bad state after take")
	}

	s.SetCapacity(10)
	if s.available != 0 {
		t.Error("bad state after adjust")
	}

	s.Give(75)
	if s.available != 10 {
		t.Error("bad state after give")
	}
}

func TestByteSemaphoreGiveMore(t *testing.T) {
	t.Parallel()

	// We shouldn't end up with more available than we have capacity...

	s := New(100)

	s.Take(150)
	if s.available != 0 {
		t.Errorf("bad state after large take")
	}

	s.Give(150)
	if s.available != 100 {
		t.Errorf("bad state after large take + give")
	}

	s.Take(150)
	s.SetCapacity(125)
	// available was zero before, we're increasing capacity by 25
	if s.available != 25 {
		t.Errorf("bad state after setcap")
	}

	s.Give(150)
	if s.available != 125 {
		t.Errorf("bad state after large take + give with adjustment")
	}
}

func TestCapacityDebtExactGrant(t *testing.T) {
	s := New(2)
	a, err := s.AcquireWithContext(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.AcquireWithContext(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCapacity(1)
	a()
	if s.Available() != 0 {
		t.Fatal("capacity debt lost")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.AcquireWithContext(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third grant while second held: %v", err)
	}
	b()
	if s.Available() != 1 {
		t.Fatal("capacity not restored")
	}
	s.SetCapacity(0)
	unlimited, err := s.AcquireWithContext(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCapacity(2)
	large, err := s.AcquireWithContext(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCapacity(4)
	small, err := s.AcquireWithContext(t.Context(), 2)
	if err != nil {
		t.Fatal(err)
	}
	unlimited()
	if s.Available() != 0 {
		t.Fatal("unlimited grant released another owner's capacity")
	}
	large()
	if s.Available() != 2 {
		t.Fatal("oversized grant returned more than it acquired")
	}
	small()
	if s.Available() != 4 {
		t.Fatal("incorrect final capacity")
	}
}

func TestMultiSemaphoreCancellationRollback(t *testing.T) {
	a, b := New(1), New(1)
	b.Take(1)
	defer b.Give(1)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := (MultiSemaphore{a, nil, b}).TakeWithContext(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected acquisition result: %v", err)
	}
	if a.Available() != 1 || b.Available() != 0 {
		t.Fatal("failed acquisition leaked prefix or released foreign grant")
	}
}

// Full allocations keep their actual debt across disable, resize and release,
// independently of the compatibility API's capacity-clamped grants.
func TestFullAllocationDebt(t *testing.T) {
	s := New(0)
	first, err := s.AcquireFullWithContext(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.AcquireFullWithContext(t.Context(), 2)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCapacity(4)
	if s.Available() != 0 {
		t.Fatal("unlimited allocation debt lost")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.AcquireFullWithContext(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("grant despite outstanding debt: %v", err)
	}
	first()
	if s.Available() != 2 {
		t.Fatal("wrong partial release")
	}
	second()
	s.SetCapacity(1)
	large, err := s.AcquireFullWithContext(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCapacity(4)
	if s.Available() != 1 {
		t.Fatal("oversized allocation debt lost")
	}
	large()
	if s.Available() != 4 {
		t.Fatal("allocation debt leaked")
	}
}

func TestFullAllocationMultiCancellation(t *testing.T) {
	a, b := New(0), New(1)
	held, err := b.AcquireFullWithContext(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := (MultiSemaphore{a, nil, b}).AcquireFullWithContext(ctx, 3); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected acquisition result: %v", err)
	}
	a.SetCapacity(4)
	if a.Available() != 4 || b.Available() != 0 {
		t.Fatal("partial acquisition leaked debt or released another owner")
	}
	held()
}
