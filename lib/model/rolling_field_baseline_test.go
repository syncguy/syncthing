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

// Regression of the field failure on 31d8791. A short tail and eight
// shifted full blocks must wait for the busy Finder without network debt,
// even after the old drain timeout has elapsed.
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
	dummy := &rollingGrant{}
	c.active = dummy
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
	defer func() {
		cancel()
		c.release(dummy)
		<-done
		iter.sealAndWait()
		state.fail(errors.New("test retires outstanding network tickets"))
		for len(pulls) > 0 {
			finishPullTicket(ctx, <-pulls, out, pullResult{})
		}
	}()
	stage10Wait(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.offers) == 1
	})
	elapsed.Store(int64(rollingDrainTimeout + time.Second))
	c.changed()
	state.mut.RLock()
	owners := state.netOwners
	state.mut.RUnlock()
	if owners != 0 || len(pulls) != 0 {
		t.Fatal("network work before Finder decision")
	}
	c.release(dummy)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("producer did not return after Finder grant")
	}
	iter.sealAndWait()
	if got := state.Progress().CopiedFromOriginShifted; got != 8 {
		t.Fatalf("shifted blocks: %d, want 8", got)
	}
	if len(pulls) != 1 {
		t.Fatalf("network assignments: %d, want short tail only", len(pulls))
	}
	ticket := <-pulls
	pulls <- ticket
	if ticket.block.Size != 17 {
		t.Fatalf("unexpected network position: %+v", ticket.block)
	}
}
