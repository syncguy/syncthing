// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// Exactly one active search across all production folders and models.
var processFinder = newRollingCoordinator(time.Now)
var nextRollingDecision atomic.Uint64

// offerRolling transfers only the unreserved suffix, never a network ticket.
// A true result means the caller no longer owns the producer reference.
func (f *sendReceiveFolder) offerRolling(ctx context.Context, iter *rollingIteration, state copyBlocksState, pending []protocol.BlockInfo, pulls chan<- pullBlockState, out chan<- *sharedPullerState) bool {
	s := state.sharedPullerState
	started := time.Now()
	var p *rollingProducer
	var grantTime, returnTime time.Duration
	var decisionReason string
	var decisionAt time.Time
	var decisionID uint64
	outcome := func(reason string, prefix, searched int, remainder []protocol.BlockInfo, sent int) {
		var wait, drain time.Duration
		if p != nil {
			wait = max(0, p.decisionAt.Sub(p.publishedAt))
			drain = p.drainTime
		}
		var remainingBytes, dispatchedBytes int64
		for i, block := range remainder {
			remainingBytes += int64(block.Size)
			if i < sent {
				dispatchedBytes += int64(block.Size)
			}
		}
		queueRollingLog(f.sl, "Rolling Adler-32 outcome", "file", s.file.Name, "attempt", s.attemptID, "attemptID", s.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
			"reason", reason, "decisionReason", decisionReason, "decisionID", decisionID, "decisionUnixNano", decisionAt.UnixNano(), "targets", len(pending), "reservedPrefix", prefix, "searchTargets", searched,
			"unmatched", len(remainder), "dispatched", sent, "discarded", len(remainder)-sent,
			"remainderBytes", remainingBytes, "dispatchedBytes", dispatchedBytes, "discardedBytes", remainingBytes-dispatchedBytes,
			"waitMs", wait.Milliseconds(), "drainMs", drain.Milliseconds(), "grantMs", grantTime.Milliseconds(),
			"returnMs", returnTime.Milliseconds(), "prefixSendWaitMs", 0,
			"targetBytes", s.file.Size, "basisBytes", s.curFile.Size, "elapsedMs", time.Since(started).Milliseconds())
	}
	eligible := 0
	for _, block := range pending {
		if block.Size == s.file.BlockSize() && block.WeakHash != 0 {
			eligible++
		} else {
			s.recordRollingReason(block, traceInapplicable, false)
		}
	}
	decision := func(reason string, searched int) {
		decisionReason, decisionAt, decisionID = reason, time.Now(), nextRollingDecision.Add(1)
		metricRollingDecisions.WithLabelValues(reason).Inc()
		queueRollingLog(f.sl, "Rolling Adler-32 decision", "file", s.file.Name, "attemptID", s.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
			"reason", reason, "decisionID", decisionID, "decisionUnixNano", decisionAt.UnixNano(), "targets", len(pending), "eligibleTargets", eligible, "searchTargets", searched, "reservedPrefix", 0)
	}
	failedReason := func(err error) string {
		if errors.Is(err, errPullGenerationChanged) {
			return "stale"
		}
		if errors.Is(err, errRollingBasisModified) {
			return "basis_changed"
		}
		return rollingDiagnosticReason(err, "file_failed")
	}
	// An accepted continuation holds the original producer reference until
	// the last ticket has been sent or the attempt has failed. Its cursor is
	// rotated by the iteration's single network sender, not by Finder.
	submitReturn := func(reason string, first, searched int, remaining []protocol.BlockInfo, returnStart time.Time) {
		// A fully local image has no network work to schedule. In
		// particular, a saturated pull channel must not delay finishing it.
		if len(remaining) == 0 {
			if err := f.revalidateRolling(ctx, s); err != nil {
				s.fail(err)
			}
			if err := s.failed(); err != nil {
				reason = failedReason(err)
			}
			returnTime = time.Since(returnStart)
			outcome(reason, first, searched, remaining, 0)
			if s.releaseProducer() {
				out <- s
			}
			return
		}
		sent := 0
		iter.submitRemainder(func() bool {
			if sent == 0 {
				if err := f.revalidateRolling(ctx, s); err != nil {
					s.fail(err)
				}
			}
			if sent < len(remaining) && s.failed() == nil && dispatchPull(ctx, s, remaining[sent], pulls) {
				sent++
				if sent < len(remaining) {
					return true
				}
			}
			if err := s.failed(); err != nil {
				reason = failedReason(err)
			}
			returnTime = time.Since(returnStart)
			outcome(reason, first, searched, remaining, sent)
			if s.releaseProducer() {
				out <- s
			}
			return false
		})
	}
	direct := func(reason string) bool {
		decision(reason, 0)
		s.rollingLease.releasePreparation()
		for _, block := range pending {
			s.recordRollingReason(block, rollingAdmissionTrace(reason), true)
		}
		submitReturn(reason, 0, 0, pending, time.Now())
		return true
	}
	// Opening/truncating can be very slow on a physical disk. Finish it
	// before publication and before starting the optional search budget.
	prepStart := time.Now()
	if s.rollingLease != nil {
		prepStart = s.rollingLease.admittedAt
	}
	if _, err := s.tempFile(); err != nil {
		s.fail(err)
		s.rollingLease.releasePreparation()
		decision("prepare_failed", 0)
		outcome("prepare_failed", 0, 0, pending, 0)
		return false
	}
	var queueTime time.Duration
	if l := s.rollingLease; l != nil && !l.queuedAt.IsZero() {
		queueTime = l.admittedAt.Sub(l.queuedAt)
	}
	queueRollingLog(f.sl, "Rolling Adler-32 prepared", "file", s.file.Name, "attemptID", s.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
		"prepareMs", time.Since(prepStart).Milliseconds(), "queueMs", queueTime.Milliseconds(), "inspectMs", s.rollingInspectTime.Milliseconds(),
		"openMs", s.rollingOpenTime.Milliseconds(), "nativeMs", s.rollingNativeTime.Milliseconds())
	if !s.hasCurFile || s.curFile.IsInvalid() || s.curFile.IsDeleted() || s.curFile.Type != protocol.FileInfoTypeFile {
		return direct("invalid_basis")
	}
	if eligible == 0 {
		return direct("no_hashes")
	}
	s.tuning = f.rollingTuning()
	p = &rollingProducer{
		iter: iter, ctx: ctx,
		width: int64(s.file.BlockSize()), count: eligible, maxTargets: s.tuning.maxTargets,
		policy: rollingPolicyOffer{
			folder: s.folder, bumped: s.rollingBumped,
			targetBytes: s.file.Size, scanBytes: min(s.curFile.Size, s.tuning.scanBytes),
			minRemainingPct: s.tuning.minRemainingPct, customThreshold: true,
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
		transferred := false
		defer func() {
			if !transferred && s.releaseProducer() {
				out <- s
			}
		}()
		retired := false
		retireGrant := func() {
			if retired {
				return
			}
			retired = true
			grantTime = max(0, iter.coord.now().Sub(grantedAt))
			s.mut.Lock()
			s.rollingActive = false
			s.updated = time.Now()
			s.mut.Unlock()
			s.rollingLease.releasePreparation()
			release()
		}
		defer retireGrant()
		if err := f.revalidateRolling(ctx, s); err != nil {
			for _, block := range pending[first:] {
				s.recordRollingReason(block, traceInterrupted, true)
			}
			s.fail(err)
			decision(failedReason(err), 0)
			retireGrant()
			outcome(failedReason(err), first, 0, pending[first:], 0)
			return
		}
		queueRollingLog(f.sl, "Rolling Adler-32 granted", "file", s.file.Name, "attemptID", s.attemptID, "attemptEpoch", fileIndexAttemptEpoch, "searchTargets", eligible)
		searchReason := "granted"
		remaining := f.copyShiftedBlocksWithRelease(ctx, state, pending[first:], f.Filesystem(), retireGrant, func(reason string) {
			searchReason = reason
		}, grantedAt)
		retireGrant()
		decision(searchReason, eligible)
		returnStart := time.Now()
		transferred = true
		submitReturn(searchReason, first, eligible, remaining, returnStart)
	}
	c := iter.coord
	c.publish(p)
	wait := time.NewTimer(rollingReadyWait)
	defer wait.Stop()
	for {
		_, mode := c.next(p)
		switch mode {
		case rollingTaken:
			return true
		case rollingGone:
			for _, block := range pending[p.next:] {
				s.recordRollingReason(block, traceInterrupted, true)
			}
			s.fail(ctx.Err())
			s.rollingLease.releasePreparation()
			decision(p.reason, 0)
			outcome(p.reason, p.next, 0, pending[p.next:], 0)
			return false
		case rollingDirect:
			return direct(p.reason)
		case rollingLive, rollingFrozen:
			select {
			case <-p.wake:
			case <-wait.C:
				c.expireReady(p)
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
