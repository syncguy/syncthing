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
)

func TestRollingFinderPipelineCapacity(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100)
	if a == nil || p.admitLocked(100) != nil {
		t.Fatal("preparation must be exclusive")
	}
	p.mu.Unlock()
	a.accepted(40)
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(200)
	if b == nil || p.admitLocked(100) != nil {
		t.Fatal("second file should be admitted, third must wait")
	}
	p.mu.Unlock()
	if b.otherRemaining() != 60 {
		t.Fatal("wrong outstanding space reservation")
	}
	b.releasePreparation()
	p.mu.Lock()
	if p.admitLocked(100) != nil {
		t.Fatal("third file admitted while two remain active")
	}
	p.mu.Unlock()
	a.close()
	p.mu.Lock()
	c := p.admitLocked(100)
	p.mu.Unlock()
	if c == nil {
		t.Fatal("closed image did not release its capacity")
	}
	b.close()
	c.close()
}

func TestRollingFinderPipelineWriteCancellation(t *testing.T) {
	p := newRollingPipeline()
	p.mu.Lock()
	a := p.admitLocked(100)
	p.mu.Unlock()
	a.releasePreparation()
	p.mu.Lock()
	b := p.admitLocked(100)
	p.mu.Unlock()
	defer a.close()
	defer b.close()
	unlock, err := a.lockIO(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		release, err := b.lockIO(ctx)
		if err == nil {
			release()
		}
		result <- err
	}()
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("waiting mutation ignored cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("mutation wait stuck")
	}
	unlock()
	release, err := b.lockIO(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestRollingFinderPipelineQueueBypass(t *testing.T) {
	q := newJobQueue()
	q.Push("image", 100, time.Now())
	q.Push("small", 1, time.Now())
	entry, ok, queued := q.popForPullMatching(func(e jobQueueEntry) bool { return e.size < 100 })
	if !ok || !queued || entry.name != "small" || q.lenQueued() != 1 {
		t.Fatal("ordinary file could not bypass an unadmitted image")
	}
	entry, ok = q.popForPull()
	if !ok || entry.name != "image" {
		t.Fatal("waiting image was lost")
	}
}
