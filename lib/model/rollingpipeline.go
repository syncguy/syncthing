// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Conservative one-disk profile, shared by all receive folders. The
// preparation slot covers temp inspection, native copying and Finder. A
// second file may own network remainder work, but not another preparation.
// No lock is held while waiting for TCP. The jobQueue remains the only queue.
var processRollingPipeline = newRollingPipeline()

type rollingPipeline struct {
	mu      sync.Mutex
	prep    *rollingFileLease
	active  map[*rollingFileLease]struct{}
	changed chan struct{}
	io      chan struct{}
}

type rollingFileLease struct {
	pipeline   *rollingPipeline
	remaining  atomic.Int64
	admittedAt time.Time
}

func newRollingPipeline() *rollingPipeline {
	return &rollingPipeline{
		active:  make(map[*rollingFileLease]struct{}),
		changed: make(chan struct{}),
		io:      make(chan struct{}, 1),
	}
}

// Called with p.mu held. Admission is before any temp inspection or space
// check. Keep one remaining-byte reservation for every admitted image.
func (p *rollingPipeline) admitLocked(size int64) *rollingFileLease {
	if p.prep != nil || len(p.active) >= 2 {
		return nil
	}
	l := &rollingFileLease{pipeline: p, admittedAt: time.Now()}
	l.remaining.Store(max(0, size))
	p.prep = l
	p.active[l] = struct{}{}
	return l
}

func (p *rollingPipeline) signalLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (l *rollingFileLease) releasePreparation() {
	if l == nil {
		return
	}
	p := l.pipeline
	p.mu.Lock()
	if p.prep == l {
		p.prep = nil
		p.signalLocked()
	}
	p.mu.Unlock()
}

func (l *rollingFileLease) close() {
	if l == nil {
		return
	}
	p := l.pipeline
	p.mu.Lock()
	if _, ok := p.active[l]; ok {
		delete(p.active, l)
		if p.prep == l {
			p.prep = nil
		}
		p.signalLocked()
	}
	p.mu.Unlock()
}

func (l *rollingFileLease) accepted(bytes int64) {
	if l != nil {
		l.remaining.Add(-bytes)
	}
}

func (l *rollingFileLease) otherRemaining() uint64 {
	if l == nil {
		return 0
	}
	p := l.pipeline
	p.mu.Lock()
	defer p.mu.Unlock()
	var remaining uint64
	for other := range p.active {
		if other != l {
			remaining += uint64(max(0, other.remaining.Load()))
		}
	}
	return remaining
}

// Serialize actual temp mutations, including truncate and flush. Never
// interrupt a started I/O operation or release its permit before it returns.
func (l *rollingFileLease) lockIO(ctx context.Context) (func(), error) {
	if l == nil {
		return func() {}, nil
	}
	select {
	case l.pipeline.io <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-l.pipeline.io
			return nil, err
		}
		return func() { <-l.pipeline.io }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Select an ordinary queued file when a large image cannot yet be admitted.
// The reservation and the removal from the original queue are atomic with
// respect to the other folders sharing this process-wide disk profile.
func (f *sendReceiveFolder) popRollingFile(ctx context.Context) (jobQueueEntry, *rollingFileLease, bool) {
	p := processRollingPipeline
	for {
		if ctx.Err() != nil {
			return jobQueueEntry{}, nil, false
		}
		p.mu.Lock()
		var lease *rollingFileLease
		entry, ok, queued := f.queue.popForPullMatching(func(entry jobQueueEntry) bool {
			if !f.WeakHashEnabled(entry.size) {
				return true
			}
			lease = p.admitLocked(entry.size)
			return lease != nil
		})
		changed := p.changed
		p.mu.Unlock()
		if ok || !queued {
			return entry, lease, ok
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return jobQueueEntry{}, nil, false
		}
	}
}
