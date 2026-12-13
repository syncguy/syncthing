// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// Exactly one active search across all production folders and models.
var processFinder = newRollingCoordinator(time.Now)

// offerRolling transfers only the unreserved suffix, never a network ticket.
// A true result means the caller no longer owns the producer reference.
func (f *sendReceiveFolder) offerRolling(ctx context.Context, iter *rollingIteration, state copyBlocksState, pending []protocol.BlockInfo, pulls chan<- pullBlockState, out chan<- *sharedPullerState) bool {
	s := state.sharedPullerState
	if !s.hasCurFile || s.curFile.IsInvalid() || s.curFile.IsDeleted() || s.curFile.Type != protocol.FileInfoTypeFile {
		for _, block := range pending {
			if !dispatchPull(ctx, s, block, pulls) {
				break
			}
		}
		return false
	}
	p := &rollingProducer{
		iter: iter, ctx: ctx,
		width: int64(s.file.BlockSize()), count: len(pending),
		policy: rollingPolicyOffer{
			folder: s.folder, bumped: s.rollingBumped,
			targetBytes: s.file.Size, scanBytes: min(s.curFile.Size, int64(rollingScanBytes)),
		},
	}
	healthyLocked := func() bool {
		return ctx.Err() == nil && s.err == nil && s.producerHeld && !s.finishQueued && !s.closing && !s.closed
	}
	p.register = func() bool {
		s.mut.Lock()
		defer s.mut.Unlock()
		if !healthyLocked() || s.rollingOffer != nil {
			return false
		}
		s.rollingOffer = p
		return true
	}
	p.unregister = func() {
		s.mut.Lock()
		if s.rollingOffer == p {
			s.rollingOffer = nil
		}
		s.mut.Unlock()
	}
	p.snapshot = func() (int, bool) {
		s.mut.RLock()
		defer s.mut.RUnlock()
		return s.netOwners, healthyLocked() && s.rollingOffer == p
	}
	var reserved *networkTicket
	p.reserve = func(index int) bool {
		ticket, err := s.reserveTicket(ctx, pending[index])
		if err != nil {
			s.fail(err)
			return false
		}
		reserved = ticket
		return true
	}
	p.claim = func(deadline time.Time) bool {
		s.mut.Lock()
		defer s.mut.Unlock()
		if !healthyLocked() || s.netOwners != 0 || s.rollingOffer != p ||
			(!deadline.IsZero() && !iter.coord.now().Before(deadline)) {
			return false
		}
		s.rollingOffer = nil
		s.rollingActive = true
		s.updated = time.Now()
		return true
	}
	p.run = func(first int, grantedAt time.Time, release func()) {
		defer func() {
			if s.releaseProducer() {
				out <- s
			}
		}()
		retireGrant := func() {
			s.mut.Lock()
			s.rollingActive = false
			s.updated = time.Now()
			s.mut.Unlock()
			release()
		}
		defer retireGrant()
		if err := f.revalidateRolling(ctx, s); err != nil {
			s.fail(err)
			return
		}
		remaining := f.copyShiftedBlocks(ctx, state, pending[first:], f.Filesystem(), grantedAt)
		if err := f.revalidateRolling(ctx, s); err != nil {
			s.fail(err)
			return
		}
		// The scan, candidate buffers and old handle are gone. Return the
		// sole slot before sending any unmatched block to a full channel.
		retireGrant()
		for _, block := range remaining {
			if !dispatchPull(ctx, s, block, pulls) {
				break
			}
		}
	}
	c := iter.coord
	c.publish(p)
	for {
		index, mode := c.next(p)
		if index >= 0 {
			// This ticket was reserved under G -> S before releasing G.
			// No coordinator can take this position even if send blocks.
			select {
			case pulls <- pullBlockState{sharedPullerState: s, block: pending[index], ticket: reserved}:
			case <-ctx.Done():
				s.fail(ctx.Err())
				s.completeTicket(ctx, reserved, pullResult{})
			}
			reserved = nil
		}
		switch mode {
		case rollingTaken:
			return true
		case rollingGone:
			s.fail(ctx.Err())
			return false
		case rollingDirect:
			// An unregistered Direct producer owns its entire suffix;
			// no further coordinator lock is needed.
			for _, block := range pending[p.next:] {
				if !dispatchPull(ctx, s, block, pulls) {
					break
				}
			}
			return false
		case rollingFrozen:
			select {
			case <-p.wake:
			case <-ctx.Done():
			}
		}
	}
}

func (f *sendReceiveFolder) revalidateRolling(ctx context.Context, s *sharedPullerState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.failed(); err != nil {
		return err
	}
	if s.verifyGeneration {
		return checkPullGeneration(ctx, f.model.sdb, f.folderID, s.file, s.curFile, s.hasCurFile)
	}
	return nil
}
