// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/lib/config"
)

// One preparation/Finder across receive folders. The optional active-file
// limit is independent of network and write concurrency. Waiting folders
// carry only admission age; the jobQueue remains the only file queue.
var processRollingPipeline = newRollingPipeline()

type rollingPipeline struct {
	mu      sync.Mutex
	prep    *rollingFileLease
	active  map[*rollingFileLease]struct{}
	changed chan struct{}
	waiting map[*sendReceiveFolder]uint64
	serial  uint64
}

type rollingFileLease struct {
	pipeline   *rollingPipeline
	remaining  atomic.Int64
	admittedAt time.Time
	queuedAt   time.Time
	volume     string // protected by pipeline.mu; empty is unknown
}

func newRollingPipeline() *rollingPipeline {
	return &rollingPipeline{
		active:  make(map[*rollingFileLease]struct{}),
		changed: make(chan struct{}),
		waiting: make(map[*sendReceiveFolder]uint64),
	}
}

// Called with p.mu held. Admission is before any temp inspection or space
// check. Keep one remaining-byte reservation for every admitted image.
func (p *rollingPipeline) admitLocked(size int64, limit int) *rollingFileLease {
	if p.prep != nil || (limit > 0 && len(p.active) >= limit) {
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

func (l *rollingFileLease) setVolume(volume string) {
	p := l.pipeline
	p.mu.Lock()
	l.volume = volume
	p.mu.Unlock()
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
		if other != l && (l.volume == "" || other.volume == "" || l.volume == other.volume) {
			bytes := uint64(max(0, other.remaining.Load()))
			if bytes > ^uint64(0)-remaining {
				return ^uint64(0)
			}
			remaining += bytes
		}
	}
	return remaining
}

// Actual writes use the existing per-folder limiter and each writer's
// close barrier. No process-wide disk permit is held by a different image.
func (l *rollingFileLease) lockIO(ctx context.Context) (func(), error) {
	if l != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return func() {}, nil
}

// Admission is FIFO among continuously waiting folders, independent of P1
// among published Finder offers. Register only a contender, not another file
// queue. Drop the registration on ordinary-file bypass or cancellation.
func (p *rollingPipeline) admitFolderLocked(f *sendReceiveFolder, size int64, limit int) *rollingFileLease {
	if _, ok := p.waiting[f]; !ok {
		p.serial++
		p.waiting[f] = p.serial
	}
	for _, serial := range p.waiting {
		if serial < p.waiting[f] {
			return nil
		}
	}
	return p.admitLocked(size, limit)
}

func (p *rollingPipeline) forgetFolder(f *sendReceiveFolder) {
	p.mu.Lock()
	if _, ok := p.waiting[f]; ok {
		delete(p.waiting, f)
		p.signalLocked()
	}
	p.mu.Unlock()
}

func (p *rollingPipeline) configurationChanged() {
	p.mu.Lock()
	p.signalLocked()
	p.mu.Unlock()
}

// Select ordinary queued work when an eligible image cannot yet be admitted.
func (f *sendReceiveFolder) popRollingFile(ctx context.Context) (jobQueueEntry, *rollingFileLease, bool) {
	p := processRollingPipeline
	defer p.forgetFolder(f)
	for {
		if ctx.Err() != nil {
			return jobQueueEntry{}, nil, false
		}
		p.mu.Lock()
		limit := f.model.cfg.Options().RollingMaxActiveImages
		var lease *rollingFileLease
		entry, ok, queued := f.queue.popForPullMatching(func(entry jobQueueEntry) bool {
			if !f.WeakHashEnabled(entry.size) {
				return true
			}
			lease = p.admitFolderLocked(f, entry.size, limit)
			if lease != nil {
				lease.queuedAt = entry.queuedAt
			}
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

// Unlike the ordinary minDiskFree policy, a RH admission requires a known
// capacity even when the configured reserve is zero. Credit verified temp
// bytes only; unknown volume identities conservatively count against all.
func (f *sendReceiveFolder) checkRollingSpace(l *rollingFileLease, parent string) error {
	// Snapshot reservations before sampling free space. Completion of a
	// concurrent write between the two samples is conservative in this
	// order; sampling free space first could count those bytes twice.
	required := uint64(max(0, l.remaining.Load()))
	other := l.otherRemaining()
	usage, err := f.mtimefs.Usage(parent)
	if err != nil {
		return fmt.Errorf("checking rolling temporary space: %w", err)
	}
	if usage.Total == 0 {
		return errors.New("unknown rolling temporary filesystem capacity")
	}
	if other > ^uint64(0)-required || required+other > usage.Free {
		return errors.New("insufficient free space for rolling temporary files")
	}
	usage.Free -= required + other
	return config.CheckFreeSpace(f.MinDiskFree, usage)
}

// This is a request-specific liveness deadline, not a Finder/drain budget.
// A slow but working 16 MiB block has fifteen minutes to arrive. Parent
// cancellation remains distinguishable from a timed-out peer.
const rollingRequestTimeout = 15 * time.Minute

func rollingRequestContext(ctx context.Context, rolling bool) (context.Context, context.CancelFunc) {
	if rolling {
		return context.WithTimeout(ctx, rollingRequestTimeout)
	}
	return ctx, func() {}
}

func rollingRequestError(parent, request context.Context, err error) error {
	if parent.Err() == nil && errors.Is(request.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("rolling block request exceeded %s", rollingRequestTimeout)
	}
	return err
}
