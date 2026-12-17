// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"sync"
	"time"
)

const rollingDrainTimeout = 20 * time.Second
const rollingReadyWait = 65 * time.Minute

type rollingProducerMode uint8

const (
	rollingLive rollingProducerMode = iota
	rollingFrozen
	rollingTaken
	rollingDirect
	rollingGone
)

// rollingIteration owns the extra workers and watchers. Seal only after all
// original producers have exited, and wait before closing the pull channel.
type rollingIteration struct {
	coord  *rollingCoordinator
	wg     sync.WaitGroup
	sealed bool // under coord.mu

	// Active file continuations only, not admission candidates. A single
	// sender per iteration rotates these cursors, independently of Finder.
	returnMu  sync.Mutex
	returns   []func() bool
	returning bool
}

// All hooks except run are short state-only operations invoked under the
// coordinator lock. They may take the file lock, never the reverse. claim
// atomically verifies zero network owners and unregisters this producer.
// A ready producer cannot reserve any network position before its decision.
// run releases the slot after closing the source, before network return.
type rollingProducer struct {
	iter        *rollingIteration
	ctx         context.Context
	policy      rollingPolicyOffer
	width       int64
	count, next int
	maxTargets  int // zero uses the original default in isolated tests
	mode        rollingProducerMode
	reason      string // terminal admission decision under coordinator lock
	publishedAt time.Time
	decisionAt  time.Time
	drainTime   time.Duration
	wake        chan struct{}
	register    func() bool
	unregister  func()
	snapshot    func() (net int, valid bool)
	reserve     func(index int) bool
	claim       func(deadline time.Time) bool
	run         func(first int, grantedAt time.Time, release func())
}

type rollingIntent struct {
	p         *rollingProducer
	startedAt time.Time
	deadline  time.Time
	stop      chan struct{}
}

type rollingGrant struct {
	p         *rollingProducer
	first     int
	grantedAt time.Time
}

type rollingCoordinator struct {
	mu         sync.Mutex
	offers     map[*rollingProducer]struct{}
	active     *rollingGrant
	draining   *rollingIntent
	serial     uint64
	lastFolder string
	now        func() time.Time
}

func newRollingCoordinator(now func() time.Time) *rollingCoordinator {
	return &rollingCoordinator{offers: make(map[*rollingProducer]struct{}), now: now}
}

func (i *rollingIteration) sealAndWait() {
	c := i.coord
	c.mu.Lock()
	i.sealed = true
	actions := c.reconcileLocked(nil)
	c.mu.Unlock()
	runRollingActions(actions)
	i.wg.Wait()
}

func runRollingActions(actions []func()) {
	for _, action := range actions {
		action()
	}
}

func wakeRollingProducer(p *rollingProducer) {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (c *rollingCoordinator) publish(p *rollingProducer) {
	c.mu.Lock()
	p.wake = make(chan struct{}, 1)
	p.publishedAt = c.now()
	p.mode = rollingDirect
	p.reason = "below_policy"
	maxTargets := p.maxTargets
	if maxTargets == 0 {
		maxTargets = rollingMaxHashes
	}
	switch {
	case p.iter.sealed || p.ctx.Err() != nil:
		p.reason = "cancelled"
	case p.count > maxTargets:
		p.reason = "too_many_targets"
	case p.count <= 0 || p.width <= 0 || p.width > 16<<20 || p.policy.scanBytes < p.width:
		p.reason = "invalid_geometry"
	}
	if !p.iter.sealed && p.ctx.Err() == nil && p.count > 0 && p.count <= maxTargets &&
		p.width > 0 && p.width <= 16<<20 && p.policy.scanBytes >= p.width {
		p.policy.eligibleBytes = int64(p.count) * p.width
		if _, ok := rollingPolicyValue(p.policy); ok {
			p.reason = "register_failed"
		}
		if p.reason == "register_failed" && p.register() {
			c.serial++
			p.policy.serial = c.serial
			p.policy.offeredAt = c.now()
			p.mode = rollingLive
			p.reason = ""
			c.offers[p] = struct{}{}
		}
	}
	actions := c.reconcileLocked(nil)
	if p.mode == rollingDirect && p.decisionAt.IsZero() {
		p.decisionAt = c.now()
	}
	c.mu.Unlock()
	runRollingActions(actions)
}

// next observes the terminal admission decision. A live offer waits; neither
// a busy Finder nor a detached remainder can turn it into network traffic.
func (c *rollingCoordinator) next(p *rollingProducer) (int, rollingProducerMode) {
	c.mu.Lock()
	var actions []func()
	if p.mode != rollingTaken && p.mode != rollingGone && p.ctx.Err() != nil {
		p.reason = "cancelled"
		actions = c.withdrawLocked(p, rollingGone, actions)
	}
	actions = c.reconcileLocked(actions)
	mode := p.mode
	c.mu.Unlock()
	runRollingActions(actions)
	return -1, mode
}

// Expire only a published, fully prepared offer. No queue-entry timer is
// started while it waits for disk/preparation admission.
func (c *rollingCoordinator) expireReady(p *rollingProducer) {
	c.mu.Lock()
	var actions []func()
	if (p.mode == rollingLive || p.mode == rollingFrozen) && !c.now().Before(p.publishedAt.Add(rollingReadyWait)) {
		p.reason = "ready_timeout"
		actions = c.withdrawLocked(p, rollingDirect, actions)
		actions = c.reconcileLocked(actions)
	}
	c.mu.Unlock()
	runRollingActions(actions)
}

func (c *rollingCoordinator) changed() {
	c.mu.Lock()
	actions := c.reconcileLocked(nil)
	c.mu.Unlock()
	runRollingActions(actions)
}

func (c *rollingCoordinator) clearIntentLocked(actions []func()) []func() {
	if d := c.draining; d != nil {
		c.draining = nil
		d.p.drainTime += max(0, c.now().Sub(d.startedAt))
		actions = append(actions, func() { close(d.stop) })
	}
	return actions
}

func (c *rollingCoordinator) withdrawLocked(p *rollingProducer, mode rollingProducerMode, actions []func()) []func() {
	if _, ok := c.offers[p]; ok {
		delete(c.offers, p)
		p.unregister()
	}
	if c.draining != nil && c.draining.p == p {
		actions = c.clearIntentLocked(actions)
	}
	p.mode = mode
	if p.decisionAt.IsZero() {
		p.decisionAt = c.now()
	}
	return append(actions, func() { wakeRollingProducer(p) })
}

func (c *rollingCoordinator) eligibleLocked(p *rollingProducer) (net int, valid, eligible bool) {
	if p.iter.sealed || p.ctx.Err() != nil || p.next == p.count {
		return 0, false, false
	}
	net, valid = p.snapshot()
	if !valid {
		return net, false, false
	}
	_, good := rollingPolicyValue(p.policy)
	if !good {
		return net, false, false
	}
	return net, true, true
}

func (c *rollingCoordinator) bestLocked(readyOnly bool) *rollingProducer {
	var producers []*rollingProducer
	var policies []rollingPolicyOffer
	for p := range c.offers {
		if p.mode != rollingLive {
			continue
		}
		net, _, eligible := c.eligibleLocked(p)
		if !eligible || (readyOnly && net != 0) {
			continue
		}
		producers = append(producers, p)
		policies = append(policies, p.policy)
	}
	if idx := selectRollingOffer(policies, c.lastFolder); idx >= 0 {
		return producers[idx]
	}
	return nil
}

func (c *rollingCoordinator) reconcileLocked(actions []func()) []func() {
	if c.active != nil {
		return actions
	}
	for {
		for p := range c.offers {
			_, valid, eligible := c.eligibleLocked(p)
			if !c.now().Before(p.publishedAt.Add(rollingReadyWait)) {
				p.reason = "ready_timeout"
				actions = c.withdrawLocked(p, rollingDirect, actions)
			} else if !valid {
				p.reason = "below_policy"
				if p.ctx.Err() != nil || p.iter.sealed {
					p.reason = "cancelled"
				}
				actions = c.withdrawLocked(p, rollingDirect, actions)
			} else if !eligible {
				p.policy.missedTurns = 0
			}
		}
		var p *rollingProducer
		if d := c.draining; d != nil {
			net, valid, eligible := c.eligibleLocked(d.p)
			switch {
			case !valid || !eligible || !c.now().Before(d.deadline):
				d.p.reason = "drain_timeout"
				if !valid || !eligible {
					d.p.reason = "drain_invalid"
				}
				actions = c.withdrawLocked(d.p, rollingDirect, actions)
				continue
			case net == 0:
				p = d.p
			default:
				p = c.bestLocked(true)
				if p == nil {
					return actions
				}
			}
		} else {
			p = c.bestLocked(false)
		}
		if p == nil {
			return actions
		}
		net, valid, eligible := c.eligibleLocked(p)
		if !valid || !eligible {
			p.reason = "not_eligible"
			actions = c.withdrawLocked(p, rollingDirect, actions)
			continue
		}
		if net != 0 {
			// Prefer an immediately ready producer before freezing a busy one.
			if ready := c.bestLocked(true); ready != nil {
				p = ready
			} else {
				p.mode = rollingFrozen
				started := c.now()
				d := &rollingIntent{p: p, startedAt: started, deadline: started.Add(rollingDrainTimeout), stop: make(chan struct{})}
				c.draining = d
				p.iter.wg.Add(1)
				return append(actions, func() { go c.watch(d) })
			}
		}
		readyDeadline := p.publishedAt.Add(rollingReadyWait)
		deadline := readyDeadline
		if d := c.draining; d != nil && d.p == p && d.deadline.Before(deadline) {
			deadline = d.deadline
		}
		if !p.claim(deadline) {
			p.reason = "claim_failed"
			if !c.now().Before(readyDeadline) {
				p.reason = "ready_timeout"
			} else if !c.now().Before(deadline) {
				p.reason = "drain_timeout"
			}
			actions = c.withdrawLocked(p, rollingDirect, actions)
			continue
		}
		delete(c.offers, p)
		if d := c.draining; d != nil {
			if d.p != p {
				// Only displace the frozen producer after a successful claim.
				d.p.reason = "ready_competitor"
				actions = c.withdrawLocked(d.p, rollingDirect, actions)
			} else {
				actions = c.clearIntentLocked(actions)
			}
		}
		p.mode = rollingTaken
		p.reason = "granted"
		g := &rollingGrant{p: p, first: p.next, grantedAt: c.now()}
		p.decisionAt = g.grantedAt
		c.active = g
		c.lastFolder = p.policy.folder
		p.iter.wg.Add(1)
		for other := range c.offers {
			_, _, eligible := c.eligibleLocked(other)
			if eligible {
				other.policy.missedTurns = min(3, other.policy.missedTurns+1)
			} else {
				other.policy.missedTurns = 0
			}
		}
		return append(actions, func() { wakeRollingProducer(p) }, func() { go c.runGrant(g) })
	}
}

func (c *rollingCoordinator) watch(d *rollingIntent) {
	defer d.p.iter.wg.Done()
	timer := time.NewTimer(d.deadline.Sub(c.now()))
	defer timer.Stop()
	select {
	case <-d.stop:
		return
	case <-d.p.ctx.Done():
	case <-timer.C:
	}
	c.mu.Lock()
	var actions []func()
	if c.draining == d {
		actions = c.reconcileLocked(nil)
	}
	c.mu.Unlock()
	runRollingActions(actions)
}

func (c *rollingCoordinator) release(g *rollingGrant) {
	c.mu.Lock()
	var actions []func()
	if c.active == g {
		c.active = nil
		actions = c.reconcileLocked(nil)
	}
	c.mu.Unlock()
	runRollingActions(actions)
}

func (c *rollingCoordinator) runGrant(g *rollingGrant) {
	p := g.p
	defer p.iter.wg.Done()
	defer c.release(g)
	p.run(g.first, g.grantedAt, func() { c.release(g) })
}

// submitRemainder transfers the existing producer to a shared sender. Each
// step sends at most one ticket (or retires its producer). No Finder worker
// or copier waits for the network channel. The caller remains a live
// iteration producer until submission, so sealAndWait cannot miss a sender.
func (i *rollingIteration) submitRemainder(step func() bool) {
	i.returnMu.Lock()
	i.returns = append(i.returns, step)
	if !i.returning {
		i.returning = true
		i.wg.Add(1)
		go i.sendRemainders()
	}
	i.returnMu.Unlock()
}

func (i *rollingIteration) sendRemainders() {
	defer i.wg.Done()
	for {
		i.returnMu.Lock()
		if len(i.returns) == 0 {
			i.returning = false
			i.returnMu.Unlock()
			return
		}
		step := i.returns[0]
		i.returns[0] = nil
		i.returns = i.returns[1:]
		i.returnMu.Unlock()
		if step() {
			i.returnMu.Lock()
			i.returns = append(i.returns, step)
			i.returnMu.Unlock()
		}
	}
}
