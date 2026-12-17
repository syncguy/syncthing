// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type rollingTestOwner struct {
	mu         sync.Mutex
	registered bool
	net        int
	reserved   []int
	start      chan int
	release    chan struct{}
	finish     chan struct{}
}

func newRollingTestProducer(t *testing.T, i *rollingIteration, folder string, net int) (*rollingProducer, *rollingTestOwner) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	o := &rollingTestOwner{net: net, start: make(chan int, 1), release: make(chan struct{}), finish: make(chan struct{})}
	t.Cleanup(func() { close(o.release); close(o.finish) })
	p := &rollingProducer{
		iter: i, ctx: ctx, width: 16 << 20, count: 8,
		policy: rollingPolicyOffer{folder: folder, targetBytes: 128 << 20, scanBytes: 128 << 20},
		register: func() bool {
			o.mu.Lock()
			defer o.mu.Unlock()
			o.registered = true
			return true
		},
		unregister: func() { o.mu.Lock(); o.registered = false; o.mu.Unlock() },
		snapshot:   func() (int, bool) { o.mu.Lock(); defer o.mu.Unlock(); return o.net, o.registered },
		reserve: func(index int) bool {
			o.mu.Lock()
			defer o.mu.Unlock()
			o.net++
			o.reserved = append(o.reserved, index)
			return true
		},
		claim: func(deadline time.Time) bool {
			o.mu.Lock()
			defer o.mu.Unlock()
			if o.net != 0 || !o.registered || (!deadline.IsZero() && !i.coord.now().Before(deadline)) {
				return false
			}
			o.registered = false
			return true
		},
		run: func(first int, _ time.Time, release func()) {
			o.start <- first
			<-o.release
			release()
			<-o.finish
		},
	}
	return p, o
}

func (o *rollingTestOwner) drained(c *rollingCoordinator) {
	o.mu.Lock()
	o.net = 0
	o.mu.Unlock()
	c.changed()
}

func waitRollingTestGrant(t *testing.T, o *rollingTestOwner, expected int) {
	t.Helper()
	select {
	case got := <-o.start:
		if got != expected {
			t.Fatalf("grant starts at %d, want %d", got, expected)
		}
	case <-time.After(time.Second):
		t.Fatal("grant not started")
	}
}

func assertRollingMode(t *testing.T, c *rollingCoordinator, p *rollingProducer, want rollingProducerMode) {
	t.Helper()
	c.mu.Lock()
	got := p.mode
	c.mu.Unlock()
	if got != want {
		t.Fatalf("mode %d, want %d", got, want)
	}
}

// A ready candidate keeps every position while another grant is active.
func TestRollingCoordinatorReservedPrefix(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	first, a := newRollingTestProducer(t, i, "A", 0)
	second, b := newRollingTestProducer(t, i, "B", 0)
	c.publish(first)
	waitRollingTestGrant(t, a, 0)
	c.publish(second)
	if index, mode := c.next(second); index != -1 || mode != rollingLive {
		t.Fatalf("waiting producer reserved a network position: %d %d", index, mode)
	}
	c.mu.Lock()
	g := c.active
	c.mu.Unlock()
	c.release(g)
	waitRollingTestGrant(t, b, 0)
	if index, mode := c.next(second); index != -1 || mode != rollingTaken {
		t.Fatalf("taken producer advanced: %d %d", index, mode)
	}
	third, z := newRollingTestProducer(t, i, "C", 0)
	c.publish(third)
	if index, mode := c.next(third); index != -1 || mode != rollingLive {
		t.Fatalf("third producer must wait without reserving: %d %d", index, mode)
	}
	c.mu.Lock()
	g = c.active
	c.mu.Unlock()
	c.release(g)
	// Both earlier producers are still blocked in their returns. Neither
	// may prevent the third from taking the now-free Finder.
	waitRollingTestGrant(t, z, 0)
	assertRollingMode(t, c, third, rollingTaken)
}

func TestRollingCoordinatorTimeout(t *testing.T) {
	var elapsed atomic.Int64
	start := time.Now()
	c := newRollingCoordinator(func() time.Time { return start.Add(time.Duration(elapsed.Load())) })
	i := &rollingIteration{coord: c}
	p, o := newRollingTestProducer(t, i, "A", 1)
	c.publish(p)
	assertRollingMode(t, c, p, rollingFrozen)
	elapsed.Store(int64(rollingDrainTimeout))
	c.changed()
	assertRollingMode(t, c, p, rollingDirect)
	c.mu.Lock()
	reason := p.reason
	wait, drain := p.decisionAt.Sub(p.publishedAt), p.drainTime
	c.mu.Unlock()
	if wait != rollingDrainTimeout || drain != rollingDrainTimeout {
		t.Fatalf("wrong admission timing: wait=%v drain=%v", wait, drain)
	}
	if reason != "drain_timeout" {
		t.Fatalf("reason=%q", reason)
	}
	o.drained(c)
	assertRollingMode(t, c, p, rollingDirect)
	if index, mode := c.next(p); index != -1 || mode != rollingDirect {
		t.Fatalf("timeout must preserve cursor: %d %d", index, mode)
	}
	i.sealAndWait()
}

func TestRollingCoordinatorReadyCompetitor(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	p, o := newRollingTestProducer(t, i, "A", 1)
	q, b := newRollingTestProducer(t, i, "B", 0)
	c.publish(p)
	assertRollingMode(t, c, p, rollingFrozen)
	c.publish(q)
	waitRollingTestGrant(t, b, 0)
	assertRollingMode(t, c, p, rollingDirect)
	c.mu.Lock()
	reason := p.reason
	c.mu.Unlock()
	if reason != "ready_competitor" {
		t.Fatalf("reason=%q", reason)
	}
	o.drained(c)
	assertRollingMode(t, c, p, rollingDirect)
	if index, mode := c.next(p); index != -1 || mode != rollingDirect {
		t.Fatalf("thaw must preserve cursor: %d %d", index, mode)
	}
}

func TestRollingCoordinatorAlreadyReadyCompetitor(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	j := &rollingIteration{coord: c}
	k := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	t.Cleanup(j.sealAndWait)
	t.Cleanup(k.sealAndWait)
	first, a := newRollingTestProducer(t, i, "A", 0)
	busy, _ := newRollingTestProducer(t, j, "B", 1)
	ready, z := newRollingTestProducer(t, k, "C", 0)
	busy.policy.targetBytes = 144 << 20
	busy.policy.scanBytes = 144 << 20
	ready.count = 1
	c.publish(first)
	waitRollingTestGrant(t, a, 0)
	c.publish(busy)
	c.publish(ready)
	c.mu.Lock()
	g := c.active
	c.mu.Unlock()
	c.release(g)
	waitRollingTestGrant(t, z, 0)
	assertRollingMode(t, c, busy, rollingLive)
	if index, mode := c.next(ready); index != -1 || mode != rollingTaken {
		t.Fatalf("ready competitor lost last block: %d %d", index, mode)
	}
}

func TestRollingCoordinatorFailedCompetitorClaim(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	busy, a := newRollingTestProducer(t, i, "A", 1)
	ready, _ := newRollingTestProducer(t, i, "B", 0)
	ready.claim = func(time.Time) bool { return false }
	c.publish(busy)
	assertRollingMode(t, c, busy, rollingFrozen)
	c.publish(ready)
	assertRollingMode(t, c, ready, rollingDirect)
	assertRollingMode(t, c, busy, rollingFrozen)
	a.drained(c)
	waitRollingTestGrant(t, a, 0)
}

func TestRollingCoordinatorDeadlineAtClaim(t *testing.T) {
	var elapsed atomic.Int64
	start := time.Now()
	c := newRollingCoordinator(func() time.Time { return start.Add(time.Duration(elapsed.Load())) })
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	p, o := newRollingTestProducer(t, i, "A", 1)
	claim := p.claim
	p.claim = func(deadline time.Time) bool {
		elapsed.Store(int64(rollingDrainTimeout))
		return claim(deadline)
	}
	c.publish(p)
	assertRollingMode(t, c, p, rollingFrozen)
	elapsed.Store(int64(rollingDrainTimeout - 1))
	o.drained(c)
	assertRollingMode(t, c, p, rollingDirect)
	select {
	case <-o.start:
		t.Fatal("expired producer received grant")
	default:
	}
}

func TestRollingCoordinatorAdmissionReasons(t *testing.T) {
	for _, tc := range []struct {
		count  int
		target int64
		want   string
	}{
		{4097, 128 << 20, "too_many_targets"},
		{1, 128 << 30, "below_policy"},
	} {
		c := newRollingCoordinator(time.Now)
		i := &rollingIteration{coord: c}
		p, _ := newRollingTestProducer(t, i, "A", 0)
		p.count = tc.count
		p.policy.targetBytes = tc.target
		p.policy.scanBytes = tc.target
		c.publish(p)
		assertRollingMode(t, c, p, rollingDirect)
		c.mu.Lock()
		reason := p.reason
		c.mu.Unlock()
		if reason != tc.want {
			t.Fatalf("reason=%q want=%q", reason, tc.want)
		}
		i.sealAndWait()
	}
}

func TestRollingCoordinatorConfiguredTargetBudget(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	p, o := newRollingTestProducer(t, i, "A", 0)
	p.count = 4097
	p.maxTargets = 6144
	p.policy.targetBytes = int64(p.count) * p.width
	p.policy.scanBytes = 96 << 30
	c.publish(p)
	waitRollingTestGrant(t, o, 0)
}

func TestRollingCoordinatorPreparedWaitBudget(t *testing.T) {
	var elapsed atomic.Int64
	start := time.Now()
	c := newRollingCoordinator(func() time.Time { return start.Add(time.Duration(elapsed.Load())) })
	i := &rollingIteration{coord: c}
	p, _ := newRollingTestProducer(t, i, "A", 0)
	c.active = &rollingGrant{}
	c.publish(p)
	elapsed.Store(int64(rollingReadyWait - time.Second))
	c.expireReady(p)
	assertRollingMode(t, c, p, rollingLive)
	elapsed.Store(int64(rollingReadyWait))
	c.expireReady(p)
	assertRollingMode(t, c, p, rollingDirect)
	if p.reason != "ready_timeout" {
		t.Fatalf("reason=%q", p.reason)
	}
	i.sealAndWait()
}

func TestRollingCoordinatorBlockedReturnsDoNotHoldSearch(t *testing.T) {
	c := newRollingCoordinator(time.Now)
	i := &rollingIteration{coord: c}
	t.Cleanup(i.sealAndWait)
	entered := make(chan struct{})
	gate := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})
	done := make(chan int, 3)
	i.submitRemainder(func() bool {
		close(entered)
		<-gate
		done <- 1
		return false
	})
	<-entered
	i.submitRemainder(func() bool {
		done <- 2
		return false
	})
	p, o := newRollingTestProducer(t, i, "C", 0)
	c.publish(p)
	waitRollingTestGrant(t, o, 0)
	// Both return cursors still exist; the third Finder is already active.
	i.submitRemainder(func() bool {
		done <- 3
		return false
	})
	close(gate)
	for want := 1; want <= 3; want++ {
		select {
		case got := <-done:
			if got != want {
				t.Fatalf("remainder order %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("remainder sender stuck")
		}
	}
}
