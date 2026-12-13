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

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestPullOwnershipFailureWaitsForLastOwner(t *testing.T) {
	for _, producerLast := range []bool{false, true} {
		s := &sharedPullerState{
			fs:       fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
			tempName: "temp", ignorePerms: true,
			file:       protocol.FileInfo{Name: "target", Size: 4},
			copyNeeded: 2, copyTotal: 2,
		}
		s.startProducer()
		w, err := s.tempFile()
		if err != nil {
			t.Fatal(err)
		}
		defer cleanupSharedPullerState(s)

		if !s.reservePull(t.Context()) || !s.reservePull(t.Context()) {
			t.Fatal("initial reservation refused")
		}
		injected := errors.New("injected failure")
		s.fail(injected)
		if s.reservePull(t.Context()) {
			t.Fatal("reserved after failure")
		}
		if closed, _ := s.finalClose(); closed {
			t.Fatal("closed with live producer and tickets")
		}
		if s.releasePull() {
			t.Fatal("finisher elected with owners remaining")
		}

		var ready bool
		if producerLast {
			if s.releasePull() {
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
			ready = s.releasePull()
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
	s := &sharedPullerState{copyNeeded: 1, copyTotal: 1}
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
	s := &sharedPullerState{copyNeeded: 1, copyTotal: 1}
	s.startProducer()
	if !s.releaseProducer() || s.failed() == nil {
		t.Fatal("incomplete file lost its last owner without failure")
	}
}
