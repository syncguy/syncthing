// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"sync"
	"time"
)

type jobQueue struct {
	progress []string
	queued   []jobQueueEntry
	mut      sync.Mutex
}

type jobQueueEntry struct {
	name     string
	size     int64
	modified int64
	bumped   bool
	queuedAt time.Time
}

func newJobQueue() *jobQueue {
	return &jobQueue{}
}

func (q *jobQueue) Push(file string, size int64, modified time.Time) {
	q.mut.Lock()
	// The range of UnixNano covers a range of reasonable timestamps.
	q.queued = append(q.queued, jobQueueEntry{name: file, size: size, modified: modified.UnixNano(), queuedAt: time.Now()})
	q.mut.Unlock()
}

func (q *jobQueue) Pop() (string, bool) {
	entry, ok := q.popForPull()
	return entry.name, ok
}

func (q *jobQueue) popForPull() (jobQueueEntry, bool) {
	q.mut.Lock()
	defer q.mut.Unlock()

	return q.popMatchingLocked(func(jobQueueEntry) bool { return true })
}

func (q *jobQueue) popForPullMatching(ready func(jobQueueEntry) bool) (jobQueueEntry, bool, bool) {
	q.mut.Lock()
	defer q.mut.Unlock()
	entry, ok := q.popMatchingLocked(ready)
	return entry, ok, len(q.queued) > 0
}

func (q *jobQueue) popMatchingLocked(ready func(jobQueueEntry) bool) (jobQueueEntry, bool) {
	for i, entry := range q.queued {
		if !ready(entry) {
			continue
		}
		if i == 0 {
			q.queued = q.queued[1:]
		} else {
			copy(q.queued[i:], q.queued[i+1:])
			q.queued[len(q.queued)-1] = jobQueueEntry{}
			q.queued = q.queued[:len(q.queued)-1]
		}
		q.progress = append(q.progress, entry.name)
		return entry, true
	}
	return jobQueueEntry{}, false
}

// A changed global size must be admitted again with the new reservation.
func (q *jobQueue) requeueForPull(entry jobQueueEntry) {
	q.Done(entry.name)
	q.mut.Lock()
	defer q.mut.Unlock()
	q.queued = append(q.queued, entry)
}

func (q *jobQueue) BringToFront(filename string) {
	q.mut.Lock()
	defer q.mut.Unlock()

	for i, cur := range q.queued {
		if cur.name == filename {
			cur.bumped = true
			if i > 0 {
				// Shift the elements before the selected element one step to
				// the right, overwriting the selected element
				copy(q.queued[1:i+1], q.queued[0:])
			}
			// Mark the selected element even when already at the front.
			q.queued[0] = cur
			return
		}
	}
}

func (q *jobQueue) Done(file string) {
	q.mut.Lock()
	defer q.mut.Unlock()

	for i := range q.progress {
		if q.progress[i] == file {
			copy(q.progress[i:], q.progress[i+1:])
			q.progress = q.progress[:len(q.progress)-1]
			return
		}
	}
}

// Jobs returns a paginated list of file currently being pulled and files queued
// to be pulled. It also returns how many items were skipped.
func (q *jobQueue) Jobs(page, perpage int) ([]string, []string, int) {
	q.mut.Lock()
	defer q.mut.Unlock()

	toSkip := (page - 1) * perpage
	plen := len(q.progress)
	qlen := len(q.queued)

	if tot := plen + qlen; tot <= toSkip {
		return nil, nil, tot
	}

	if plen >= toSkip+perpage {
		progress := make([]string, perpage)
		copy(progress, q.progress[toSkip:toSkip+perpage])
		return progress, nil, toSkip
	}

	var progress []string
	if plen > toSkip {
		progress = make([]string, plen-toSkip)
		copy(progress, q.progress[toSkip:plen])
		toSkip = 0
	} else {
		toSkip -= plen
	}

	var queued []string
	if qlen-toSkip < perpage-len(progress) {
		queued = make([]string, qlen-toSkip)
	} else {
		queued = make([]string, perpage-len(progress))
	}
	for i := range queued {
		queued[i] = q.queued[i+toSkip].name
	}

	return progress, queued, (page - 1) * perpage
}

func (q *jobQueue) Reset() {
	q.mut.Lock()
	defer q.mut.Unlock()
	q.progress = nil
	q.queued = nil
}

func (q *jobQueue) lenQueued() int {
	q.mut.Lock()
	defer q.mut.Unlock()
	return len(q.queued)
}

func (q *jobQueue) lenProgress() int {
	q.mut.Lock()
	defer q.mut.Unlock()
	return len(q.progress)
}
