// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// CI-only instrument: copied into a disposable worktree, never released.
package model

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"
)

var qualificationGateUsed, qualificationGateCanceled, qualificationGateReleased atomic.Bool

type qualificationGateReader struct {
	io.ReaderAt
	parent context.Context
	phase  string
	stopAt int
	reads  int
}

func qualificationReader(parent context.Context, r io.ReaderAt, size int64) io.ReaderAt {
	phase := os.Getenv("ST_ROLLING_QUALIFY_GATE")
	if phase != "scan" && phase != "candidate" {
		return r
	}
	if !qualificationGateUsed.CompareAndSwap(false, true) {
		return r
	}
	stopAt := 3
	if phase == "candidate" {
		stopAt = int((size+(64<<10)-1)/(64<<10)) + 1
	}
	return &qualificationGateReader{ReaderAt: r, parent: parent, phase: phase, stopAt: stopAt}
}

func (r *qualificationGateReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	r.reads++
	if r.reads != r.stopAt || err != nil || n != len(p) {
		return n, err
	}
	fmt.Fprintf(os.Stderr, "QUAL_GATE_WAIT phase=%s read=%d\n", r.phase, r.reads)
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case <-r.parent.Done():
		qualificationGateCanceled.Store(true)
		fmt.Fprintf(os.Stderr, "QUAL_GATE_CANCELED phase=%s read=%d error=%v\n", r.phase, r.reads, r.parent.Err())
		// Preserve the actual underlying read result. The production Finder
		// detects cancellation at its normal next context check.
		return n, err
	case <-timer.C:
		fmt.Fprintf(os.Stderr, "QUAL_GATE_TIMEOUT phase=%s\n", r.phase)
		return n, fmt.Errorf("qualification gate timed out without folder cancellation")
	}
}

func qualificationSlotReleased(c *rollingCoordinator) {
	if qualificationGateCanceled.Load() && qualificationGateReleased.CompareAndSwap(false, true) {
		c.mu.Lock()
		count := 0
		if c.active != nil {
			count++
		}
		c.mu.Unlock()
		fmt.Fprintf(os.Stderr, "QUAL_SLOT_RELEASED count=%d\n", count)
	}
}
