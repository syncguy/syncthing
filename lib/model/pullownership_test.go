// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestPullOwnershipFailureWaitsForLastOwner(t *testing.T) {
	for _, producerLast := range []bool{false, true} {
		s := &sharedPullerState{
			fs:       fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
			tempName: "temp", ignorePerms: true,
			file: protocol.FileInfo{
				Name: "target", Size: protocol.MinBlockSize + 4,
				Blocks: []protocol.BlockInfo{{Size: protocol.MinBlockSize}, {Offset: protocol.MinBlockSize, Size: 4}},
			},
			copyNeeded: 2, copyTotal: 2,
		}
		s.startProducer()
		w, err := s.tempFile()
		if err != nil {
			t.Fatal(err)
		}
		defer cleanupSharedPullerState(s)

		first, err := s.reserveTicket(t.Context(), s.file.Blocks[0])
		if err != nil {
			t.Fatal(err)
		}
		second, err := s.reserveTicket(t.Context(), s.file.Blocks[1])
		if err != nil {
			t.Fatal(err)
		}
		injected := errors.New("injected failure")
		s.fail(injected)
		if ticket, err := s.reserveTicket(t.Context(), s.file.Blocks[0]); ticket != nil || err == nil {
			t.Fatal("reserved after failure")
		}
		if closed, _ := s.finalClose(); closed {
			t.Fatal("closed with live producer and tickets")
		}
		if s.completeTicket(t.Context(), first, pullResult{}) {
			t.Fatal("finisher elected with owners remaining")
		}

		var ready bool
		if producerLast {
			if s.completeTicket(t.Context(), second, pullResult{}) {
				t.Fatal("finisher elected while producer still owns file")
			}
		} else if s.releaseProducer() {
			t.Fatal("finisher elected while network ticket still owns file")
		}

		if closed, _ := s.finalClose(); closed {
			t.Fatal("closed before last release")
		}
		// A worker may already have obtained the writer before failure.
		if err := writeExactAt(w, []byte("abcd"), 0); err != nil {
			t.Fatalf("writer was closed before last owner returned: %v", err)
		}
		if producerLast {
			ready = s.releaseProducer()
		} else {
			ready = s.completeTicket(t.Context(), second, pullResult{})
		}
		if !ready {
			t.Fatal("last owner did not elect finisher")
		}
		if closed, err := s.finalClose(); !closed || !errors.Is(err, injected) {
			t.Fatalf("close=%v error=%v", closed, err)
		}
		if closed, _ := s.finalClose(); closed {
			t.Fatal("closed twice")
		}
	}
}

func TestPullOwnershipUnsentCancellation(t *testing.T) {
	s := &sharedPullerState{file: protocol.FileInfo{Size: 1, Blocks: []protocol.BlockInfo{{Size: 1}}}, copyNeeded: 1, copyTotal: 1}
	s.startProducer()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if dispatchPull(ctx, s, protocol.BlockInfo{Size: 1}, make(chan pullBlockState)) {
		t.Fatal("dispatched after cancellation")
	}
	if s.netOwners != 0 || s.copyNeeded != 1 || !errors.Is(s.failed(), context.Canceled) {
		t.Fatal("cancelled reservation changed ownership or lost error")
	}
	if !s.releaseProducer() {
		t.Fatal("producer must be the last owner")
	}
}

func TestPullOwnershipIncompleteIsFailure(t *testing.T) {
	s := &sharedPullerState{file: protocol.FileInfo{Size: 1, Blocks: []protocol.BlockInfo{{Size: 1}}}, copyNeeded: 1, copyTotal: 1}
	s.startProducer()
	if !s.releaseProducer() || s.failed() == nil {
		t.Fatal("incomplete file lost its last owner without failure")
	}
}

func TestFileContextCancellationRetiresReservedTicket(t *testing.T) {
	parent, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	s := &sharedPullerState{file: protocol.FileInfo{Size: 1, Blocks: []protocol.BlockInfo{{Size: 1}}}, copyNeeded: 1, copyTotal: 1}
	s.bindFileContext(parent, 1)
	defer s.stopFileContext()
	s.startProducer()
	sibling := &sharedPullerState{}
	sibling.bindFileContext(parent, 2)
	defer sibling.stopFileContext()

	// Stopping the optional rolling search must not cancel file work.
	search, stopSearch := s.rollingSearchContext(s.fileCtx)
	stopSearch()
	if search.Err() == nil || s.fileCtx.Err() != nil {
		t.Fatal("Search cancellation escaped its scope")
	}

	result := make(chan bool, 1)
	go func() {
		result <- dispatchPull(parent, s, protocol.BlockInfo{Size: 1}, make(chan pullBlockState))
	}()
	// The channel has no receiver. Wait for the reservation, not a sleep
	// that assumes the dispatch goroutine has reached the send.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		s.mut.RLock()
		reserved := s.netOwners == 1
		s.mut.RUnlock()
		if reserved {
			break
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("Ticket was not reserved")
		}
	}

	injected := errors.New("file failure")
	s.fail(injected)
	select {
	case sent := <-result:
		if sent {
			t.Fatal("Unexpected ticket send")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("File failure did not unblock dispatch")
	}
	if s.fileCtx.Err() != context.Canceled || sibling.fileCtx.Err() != nil || parent.Err() != nil {
		t.Fatal("Incorrect cancellation scope")
	}
	if !errors.Is(s.failed(), injected) || s.netOwners != 0 || !s.releaseProducer() {
		t.Fatal("Ticket leaked or first error lost")
	}
	cancelParent()
	if sibling.fileCtx.Err() != context.Canceled {
		t.Fatal("Parent cancellation did not propagate to sibling")
	}
}

func TestFileContextCancellationBeforeFinalClose(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	s := &sharedPullerState{fs: ffs, tempName: "temp", ignorePerms: true}
	s.bindFileContext(parent, 1)
	defer s.stopFileContext()
	s.startProducer()
	if !s.releaseProducer() {
		t.Fatal("Expected sole finisher")
	}
	cancel()
	if ok, err := s.finalClose(); !ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("close=%v err=%v", ok, err)
	}
	if _, err := ffs.Stat("temp"); !fs.IsNotExist(err) {
		t.Fatalf("Cancelled finalizer created a temp file: %v", err)
	}
}
