// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"errors"
	"hash/adler32"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

// Characterize the field failure on 31d8791 before changing admission.
// The short tail owns a network ticket while all eight full blocks have
// valid shifted matches. Advance the coordinator clock, not wall time.
// Replace this characterization with the new Finder-first invariant when
// changing the scheduler: the tail must not receive an early ticket.
func TestRollingFinderFieldDrainTimeoutBaseline(t *testing.T) {
	const size = protocol.MinBlockSize
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	payload := make([]byte, 8*size+17)
	rand.New(rand.NewSource(70)).Read(payload)
	oldData := append([]byte("shift"), payload...)
	oldBlocks, err := scanner.Blocks(ctx, bytes.NewReader(oldData), size, int64(len(oldData)), nil)
	if err != nil {
		t.Fatal(err)
	}
	old := protocol.FileInfo{Name: "rolling-field.bin", Size: int64(len(oldData)), RawBlockSize: size, Blocks: oldBlocks}
	old.BlocksHash = protocol.BlocksHash(old.Blocks)
	_, f := setupSendReceiveFolder(t, old)
	f.WeakHashMinSizeMiB = 1
	writeFile(t, f.Filesystem(), old.Name, oldData)

	target := old
	target.Size = int64(len(payload))
	target.Blocks, err = scanner.Blocks(ctx, bytes.NewReader(payload), size, target.Size, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range target.Blocks {
		b := &target.Blocks[i]
		b.WeakHash = adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
	}
	target.BlocksHash = protocol.BlocksHash(target.Blocks)

	var elapsed atomic.Int64
	start := time.Now()
	c := newRollingCoordinator(func() time.Time { return start.Add(time.Duration(elapsed.Load())) })
	iter := &rollingIteration{coord: c}
	in := make(chan copyBlocksState, 1)
	pulls := make(chan pullBlockState, len(target.Blocks))
	out := make(chan *sharedPullerState, 1)
	if err := f.handleFile(ctx, target, in); err != nil {
		t.Fatal(err)
	}
	cs := <-in
	state := cs.sharedPullerState
	defer cleanupSharedPullerState(state)
	in <- cs
	close(in)
	// The field log established that preparation had already completed.
	if _, err := state.tempFile(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.copierRoutine(ctx, in, pulls, out, iter)
	}()
	var tail pullBlockState
	defer func() {
		cancel()
		<-done
		iter.sealAndWait()
		state.fail(errors.New("test retires outstanding network tickets"))
		if tail != nil {
			finishPullTicket(ctx, tail, out, pullResult{})
		}
		for len(pulls) > 0 {
			finishPullTicket(ctx, <-pulls, out, pullResult{})
		}
	}()
	select {
	case tail = <-pulls:
	case <-ctx.Done():
		t.Fatal("expected premature tail ticket")
	}
	if tail.block.Size != 17 || !state.beginTicket(tail) {
		t.Fatalf("expected short tail ownership, got %+v", tail.block)
	}

	var p *rollingProducer
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for p == nil {
		c.mu.Lock()
		if c.draining != nil {
			p = c.draining.p
		}
		c.mu.Unlock()
		if p != nil {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("Finder never entered drain")
		}
	}
	elapsed.Store(int64(rollingDrainTimeout))
	c.changed()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("producer did not exit after drain timeout")
	}
	iter.sealAndWait()
	c.mu.Lock()
	reason, reserved := p.reason, p.next
	c.mu.Unlock()
	if reason != "drain_timeout" {
		t.Fatalf("unexpected decision: %s", reason)
	}
	if got := state.Progress().CopiedFromOriginShifted; got != 0 {
		t.Fatalf("unexpected shifted blocks: %d", got)
	}
	if got := len(pulls); got != 8 {
		t.Fatalf("expected eight full blocks assigned to network, got %d", got)
	}
	// The legacy Direct transition can reserve one more position before
	// handing off its suffix. The invariant is exact network coverage,
	// not how the old coordinator partitions the reservations.
	seen := map[int64]bool{tail.block.Offset: true}
	for range len(pulls) {
		ticket := <-pulls
		pulls <- ticket
		if seen[ticket.block.Offset] {
			t.Fatalf("duplicate network position %d", ticket.block.Offset)
		}
		seen[ticket.block.Offset] = true
	}
	for _, block := range target.Blocks {
		if !seen[block.Offset] {
			t.Fatalf("missing network position %d", block.Offset)
		}
	}
	t.Logf("baseline reproduced: prepared temp, held tail, drain_timeout, zero shifted blocks, nine network assignments, reserved full-block prefix %d", reserved)
}
