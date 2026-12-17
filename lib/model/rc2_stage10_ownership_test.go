// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func stage10Wait(t *testing.T, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-timer.C:
			t.Fatal("ownership barrier not reached")
		}
	}
}

// The real offer/dispatch/retirement path, not just the policy simulator.
// Cancellation here is the folder-context boundary used by config restart;
// the separate TCP active-OFF test proves actual configuration PUT.
func TestRC2Stage10CancelOwnership(t *testing.T) {
	for _, phase := range []string{"waiting", "frozen", "return"} {
		t.Run(phase, func(t *testing.T) {
			f, state := rollingDeadlineFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			c := newRollingCoordinator(time.Now)
			iter := &rollingIteration{coord: c}
			defer func() {
				cancel()
				iter.sealAndWait()
			}()
			state.stopFileContext()
			state.bindFileContext(ctx, state.attemptID)
			var prior *networkTicket
			var dummy *rollingGrant
			pending := slices.Clone(state.blocks)
			if phase == "waiting" {
				dummy = &rollingGrant{}
				c.active = dummy
			}
			if phase == "frozen" {
				var err error
				prior, err = state.reserveTicket(ctx, pending[0])
				must(t, err)
				pending = pending[1:]
			}
			if phase == "return" {
				for i := 1; i < len(pending); i++ {
					pending[i].WeakHash = pending[0].WeakHash
				}
			}
			pulls := make(chan pullBlockState)
			out := make(chan *sharedPullerState, 1)
			result := make(chan bool, 1)
			go func() {
				result <- f.offerRolling(ctx, iter, state, pending, pulls, out)
			}()
			stage10Wait(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				state.mut.RLock()
				defer state.mut.RUnlock()
				switch phase {
				case "waiting":
					return c.active == dummy && state.rollingOffer != nil && state.netOwners == 0
				case "frozen":
					return c.draining != nil && c.draining.p == state.rollingOffer && state.netOwners == 1
				default:
					return c.active == nil && !state.rollingActive && state.netOwners == 1
				}
			})
			cancel()
			var transferred bool
			select {
			case transferred = <-result:
			case <-time.After(5 * time.Second):
				t.Fatal("canceled producer did not exit")
			}
			if transferred != (phase == "return") {
				t.Fatalf("unexpected producer handoff: %t", transferred)
			}
			if prior != nil {
				state.completeTicket(ctx, prior, pullResult{})
			}
			if !transferred {
				if !state.releaseProducer() {
					t.Fatal("last producer did not elect finisher")
				}
				out <- state.sharedPullerState
			}
			if dummy != nil {
				c.release(dummy)
			}
			iter.sealAndWait()
			state.mut.RLock()
			owners, debt, active, offer := state.netOwners, state.netBytes, state.rollingActive, state.rollingOffer
			state.mut.RUnlock()
			if owners != 0 || debt != 0 || active || offer != nil || len(out) != 1 || !errors.Is(state.failed(), context.Canceled) {
				t.Fatalf("owners=%d debt=%d active=%t offer=%v finish=%d failure=%v", owners, debt, active, offer, len(out), state.failed())
			}
			c.mu.Lock()
			empty := c.active == nil && c.draining == nil && len(c.offers) == 0
			c.mu.Unlock()
			iter.returnMu.Lock()
			empty = empty && !iter.returning && len(iter.returns) == 0
			iter.returnMu.Unlock()
			if !empty {
				t.Fatal("coordinator retained canceled work")
			}

			// A different actual file must obtain the same process slot
			// and complete all eight shifted positions without the network.
			nextFolder, next := rollingDeadlineFixture(t)
			nextIter := &rollingIteration{coord: c}
			nextPull := make(chan pullBlockState, len(next.blocks))
			nextOut := make(chan *sharedPullerState, 1)
			if !nextFolder.offerRolling(t.Context(), nextIter, next, next.blocks, nextPull, nextOut) {
				t.Fatal("next Finder did not receive grant")
			}
			nextIter.sealAndWait()
			if next.failed() != nil || len(nextPull) != 0 || len(nextOut) != 1 || next.Progress().CopiedFromOriginShifted != 8 {
				t.Fatalf("next grant not completed: %v, network=%d finish=%d", next.failed(), len(nextPull), len(nextOut))
			}
			t.Logf("phase=%s owners=0 debt=0 next grant=8/8", phase)
		})
	}
}


// Exercise actual offerRolling producers with a saturated remainder channel.
// No receiver is available until both network remainders have been accepted
// and a third, fully local image has independently reached the finisher.
func TestRC2Stage10SaturatedRemainderChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	iter := &rollingIteration{coord: newRollingCoordinator(time.Now)}
	defer func() {
		cancel()
		iter.sealAndWait()
	}()
	pulls := make(chan pullBlockState)
	out := make(chan *sharedPullerState, 3)
	var waiting []copyBlocksState
	for i := 0; i < 2; i++ {
		f, state := rollingDeadlineFixture(t)
		state.stopFileContext()
		state.bindFileContext(ctx, state.attemptID)
		pending := slices.Clone(state.blocks)
		for j := range pending {
			pending[j].WeakHash = 0
		}
		if !f.offerRolling(ctx, iter, state, pending, pulls, out) {
			t.Fatal("network remainder not accepted")
		}
		waiting = append(waiting, state)
	}
	stage10Wait(t, func() bool {
		waiting[0].mut.RLock()
		defer waiting[0].mut.RUnlock()
		return waiting[0].netOwners == 1
	})
	f, local := rollingDeadlineFixture(t)
	if !f.offerRolling(ctx, iter, local, local.blocks, pulls, out) {
		t.Fatal("third Finder not admitted")
	}
	select {
	case finished := <-out:
		if finished != local.sharedPullerState || local.failed() != nil || local.Progress().CopiedFromOriginShifted != 8 {
			t.Fatal("fully local image did not finish independently")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("saturated network delayed fully local image")
	}
	cancel()
	iter.sealAndWait()
	for _, state := range waiting {
		state.mut.RLock()
		owners, debt := state.netOwners, state.netBytes
		state.mut.RUnlock()
		if owners != 0 || debt != 0 {
			t.Fatalf("network ownership leaked: %d owners, %d bytes", owners, debt)
		}
	}
	if len(out) != 2 {
		t.Fatalf("expected two canceled finishers, got %d", len(out))
	}
}
