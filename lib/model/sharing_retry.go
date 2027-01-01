// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"path/filepath"
	"slices"
	"time"

	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"golang.org/x/text/unicode/norm"
)

// Most folders have one or two files temporarily held open by an application.
// Bound the number of pending names and conservatively retry the whole folder
// if the bound is exceeded instead of dropping an unprocessed path.
const maxSharingRetryPaths = 128

const firstSharingRetry = 10 * time.Second
const maxSharingRetryDelay = 5 * time.Minute

type sharingRetryTicket struct {
	deadline time.Time
	delay    time.Duration
	message  string
}

type sharingRetryQueue struct {
	entries map[string]*sharingRetryTicket
}

func (q *sharingRetryQueue) remember(path string, err error, now time.Time) {
	path, canonErr := fs.Canonicalize(osutil.NativeFilename(path))
	if canonErr != nil || filepath.IsAbs(path) || filepath.VolumeName(path) != "" || !norm.NFC.IsNormalString(path) {
		// A non-NFC path can be renamed by the scanner; a successful
		// check for its old name is not proof that the new name was indexed.
		// Use a rooted full scan for this exceptional case.
		path = "."
	}
	if q.entries == nil {
		q.entries = make(map[string]*sharingRetryTicket)
	}
	if q.entries["."] != nil {
		return
	}
	if ticket := q.entries[path]; ticket != nil {
		ticket.message = err.Error()
		return // duplicate events must not move the deadline
	}
	ticket := &sharingRetryTicket{
		deadline: now.Add(firstSharingRetry),
		delay:    firstSharingRetry,
		message:  err.Error(),
	}
	if path == "." || len(q.entries) >= maxSharingRetryPaths {
		if path != "." {
			ticket.message = "Sharing violation retry queue full; full folder scan pending"
		}
		// Preserve the earliest due work when collapsing the queue.
		for _, old := range q.entries {
			if old.deadline.Before(ticket.deadline) {
				ticket.deadline = old.deadline
			}
		}
		clear(q.entries)
		path = "."
	}
	q.entries[path] = ticket
}

func (q *sharingRetryQueue) next() (when time.Time) {
	for _, ticket := range q.entries {
		if when.IsZero() || ticket.deadline.Before(when) {
			when = ticket.deadline
		}
	}
	return when
}

func (q *sharingRetryQueue) due(now time.Time) []string {
	paths := make([]string, 0, len(q.entries))
	for path, ticket := range q.entries {
		if !ticket.deadline.After(now) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	return paths
}

func (q *sharingRetryQueue) postpone(paths []string, now time.Time) {
	for _, path := range paths {
		if ticket := q.entries[path]; ticket != nil {
			if ticket.delay == firstSharingRetry {
				ticket.delay = 30 * time.Second
			} else {
				ticket.delay = min(ticket.delay*2, maxSharingRetryDelay)
			}
			// Backoff is counted from completion, not the start of a
			// potentially long scan.
			ticket.deadline = now.Add(ticket.delay)
		}
	}
}

func (q *sharingRetryQueue) timerChannel(timer *time.Timer, now time.Time) <-chan time.Time {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	when := q.next()
	if when.IsZero() {
		return nil
	}
	timer.Reset(max(0, when.Sub(now)))
	return timer.C
}

func (f *folder) retrySharingViolations(ctx context.Context) error {
	paths := f.sharingRetries.due(time.Now())
	if len(paths) == 0 {
		return nil
	}
	// The scanner normalizes/merges its slice in place. Keep the original
	// exact paths to back off only the tickets this attempt addressed.
	err := f.scanSubdirs(ctx, slices.Clone(paths))
	f.sharingRetries.postpone(paths, time.Now())
	return err
}

// A scan-local snapshot and explicit outcome log. New errors during the scan
// can add tickets, but cannot be considered successful by the same pass.
type sharingRetryScan struct {
	pending  map[string]*sharingRetryTicket
	resolved map[string]scanner.ScanOutcome
	failed   map[string]bool
	anyError bool
	fullWalk bool
}

func (q *sharingRetryQueue) snapshot() *sharingRetryScan {
	if len(q.entries) == 0 {
		return nil
	}
	s := &sharingRetryScan{
		pending:  make(map[string]*sharingRetryTicket, len(q.entries)),
		resolved: make(map[string]scanner.ScanOutcome),
		failed:   make(map[string]bool),
	}
	for path, ticket := range q.entries {
		s.pending[path] = ticket
	}
	return s
}

func (s *sharingRetryScan) outcomePaths() map[string]struct{} {
	paths := make(map[string]struct{}, len(s.pending))
	for path := range s.pending {
		if path != "." {
			paths[path] = struct{}{}
		}
	}
	return paths
}

func (s *sharingRetryScan) outcome(path string, outcome scanner.ScanOutcome) {
	if outcome == scanner.ScanOutcomeFullWalk {
		s.fullWalk = true
		return
	}
	if s.pending[path] != nil {
		s.resolved[path] = outcome
	}
}

func (s *sharingRetryScan) failure(path string) {
	s.anyError = true
	// A failure to traverse an ancestor is not a successful observation
	// of a pending child.
	for pending := range s.pending {
		if path == pending || fs.IsParent(pending, path) {
			s.failed[pending] = true
		}
	}
}

// A normalized directory can leave its entire subtree unvisited. Neither a
// pending descendant nor a pending wider subtree has been fully scanned in
// this pass. Keep those existing tickets without creating a new one.
func (s *sharingRetryScan) deferPrefix(path string) {
	s.anyError = true
	for pending := range s.pending {
		if path == pending || fs.IsParent(pending, path) || fs.IsParent(path, pending) {
			s.failed[pending] = true
		}
	}
}

func sharingRetryCovered(path string, subs []string) bool {
	if len(subs) == 0 {
		return true
	}
	for _, sub := range subs {
		if sub == "" || sub == "." || path == sub || fs.IsParent(path, sub) {
			return true
		}
	}
	return false
}

// Complete may only run after BOTH phases of the scan committed and
// cancellation was checked. An unsuccessful scan, an unvisited path, or a
// replaced ticket is not enough to remove a pending entry.
func (q *sharingRetryQueue) complete(s *sharingRetryScan, subs []string, confirmInactive func(string) bool) []string {
	if s == nil {
		return nil
	}
	var done []string
	for path, ticket := range s.pending {
		if q.entries[path] != ticket || !sharingRetryCovered(path, subs) {
			continue
		}
		if path == "." {
			// The aggregate ticket is cleared only when a full walk,
			// hashing and index update all completed without errors.
			if !s.fullWalk || s.anyError {
				continue
			}
		} else if s.failed[path] ||
			(s.resolved[path] != scanner.ScanOutcomeResolved && !confirmInactive(path)) {
			continue
		}
		delete(q.entries, path)
		done = append(done, path)
	}
	return done
}

// A path that has never been indexed can vanish without a scanner callback
// during a widened/full walk. Require an explicit observation of exclusion or
// absence, plus an index state consistent with it. A second sharing violation
// or an inaccessible ancestor is not evidence of absence.
func (f *folder) confirmSharingRetryInactive(path string) bool {
	excluded := f.ignores.Match(path).IsIgnored()
	if !excluded {
		switch err := osutil.TraversesSymlink(f.fs, filepath.Dir(path)); err.(type) {
		case nil:
			if _, err := f.fs.Lstat(path); !fs.IsNotExist(err) && !fs.IsErrCaseConflict(err) {
				return false
			}
		case *osutil.NotADirectoryError, *osutil.TraversesSymlinkError:
			// The normal deletion pass regards these as absent.
		default:
			return false
		}
	}
	fi, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, path)
	return err == nil && (!ok || fi.IsDeleted() || fi.IsIgnored())
}

func (f *folder) finishSharingRetryScan(s *sharingRetryScan, subs []string) {
	done := f.sharingRetries.complete(s, subs, f.confirmSharingRetryInactive)
	if len(done) == 0 {
		return
	}
	f.errorsMut.Lock()
	f.scanErrors = slices.DeleteFunc(f.scanErrors, func(fe FileError) bool {
		return slices.Contains(done, fe.Path)
	})
	f.errorsMut.Unlock()
}

// Keep the most recent error on a pending path, rather than accumulating a
// duplicate for every retry. Other scan errors retain their ordinary behavior.
func (f *folder) newSharingScanError(path string, err error) {
	f.errorsMut.Lock()
	defer f.errorsMut.Unlock()
	f.sl.Warn("Failed to scan", slogutil.FilePath(path), slogutil.Error(err))
	for i := range f.scanErrors {
		if f.scanErrors[i].Path == path {
			f.scanErrors[i].Err = err.Error()
			return
		}
	}
	f.scanErrors = append(f.scanErrors, FileError{Path: path, Err: err.Error()})
}

// Also expose the aggregate pending ticket, which did not come from a
// particular scanner callback. A failed scan never silently clears it.
func (f *folder) restoreSharingRetryErrors() {
	if len(f.sharingRetries.entries) == 0 {
		return
	}
	f.errorsMut.Lock()
	defer f.errorsMut.Unlock()
	for path, ticket := range f.sharingRetries.entries {
		if !slices.ContainsFunc(f.scanErrors, func(fe FileError) bool { return fe.Path == path }) {
			f.scanErrors = append(f.scanErrors, FileError{Path: path, Err: ticket.message})
		}
	}
}
