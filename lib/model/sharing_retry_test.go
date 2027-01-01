// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/scanner"
)

var testSharingErr = errors.New("test sharing violation")

func TestSharingRetryDeferredPrefix(t *testing.T) {
	now := time.Unix(1234, 0)
	var q sharingRetryQueue
	parent := "parent"
	prefix := filepath.Join(parent, "dir")
	descendant := filepath.Join(prefix, "archive.tib")
	sibling := filepath.Join(parent, "sibling.tib")
	for _, path := range []string{parent, prefix, descendant, sibling} {
		q.remember(path, testSharingErr, now)
	}
	s := q.snapshot()
	for path := range s.pending {
		s.outcome(path, scanner.ScanOutcomeResolved)
	}
	s.deferPrefix(prefix)
	// Even if the directory itself (or a wider parent) emitted metadata
	// and a child looks absent, the renamed subtree was not completed.
	if got := q.complete(s, nil, func(string) bool { return true }); !reflect.DeepEqual(got, []string{sibling}) {
		t.Fatal("deferred prefix cleared an overlapping pending ticket:", got)
	}
	if len(q.entries) != 3 {
		t.Fatal("deferred prefix added or lost tickets:", q.entries)
	}
	// Next scan with explicit completed outcomes can resolve the tickets.
	s = q.snapshot()
	for path := range s.pending {
		s.outcome(path, scanner.ScanOutcomeResolved)
	}
	if got := q.complete(s, nil, nil); len(got) != 3 || len(q.entries) != 0 {
		t.Fatal("completed subtree did not clear pending tickets:", got)
	}

	q.remember(".", testSharingErr, now)
	s = q.snapshot()
	s.outcome("", scanner.ScanOutcomeFullWalk)
	s.deferPrefix(prefix)
	if got := q.complete(s, nil, nil); len(got) != 0 || len(q.entries) != 1 {
		t.Fatal("aggregate ticket cleared despite an incomplete subtree:", got)
	}
}

func TestSharingRetryQueueBackoff(t *testing.T) {
	now := time.Unix(1234, 0)
	var q sharingRetryQueue
	q.remember("a.tib", testSharingErr, now)
	first := now.Add(10 * time.Second)
	q.remember("a.tib", testSharingErr, now.Add(9*time.Second))
	if got := q.next(); !got.Equal(first) {
		t.Fatalf("duplicate moved deadline: %v vs %v", got, first)
	}
	if due := q.due(first.Add(-time.Nanosecond)); len(due) != 0 {
		t.Fatalf("early retry: %v", due)
	}
	for _, wait := range []time.Duration{30, 60, 120, 240, 300, 300} {
		due := q.due(first)
		if !reflect.DeepEqual(due, []string{"a.tib"}) {
			t.Fatalf("due: %v", due)
		}
		// A long scan must not cause an immediate second attempt.
		finished := first.Add(7 * time.Minute)
		q.postpone(due, finished)
		first = finished.Add(wait * time.Second)
		if got := q.next(); !got.Equal(first) {
			t.Fatalf("backoff deadline: got %v want %v", got, first)
		}
	}
	q.remember("b.tib", testSharingErr, now)
	if due := q.due(now.Add(firstSharingRetry)); !reflect.DeepEqual(due, []string{"b.tib"}) {
		t.Fatalf("independent path deadline: %v", due)
	}
}

func TestSharingRetryQueueExplicitResolution(t *testing.T) {
	now := time.Unix(1234, 0)
	var q sharingRetryQueue
	path := filepath.Join("parent", "busy.tib")
	q.remember(path, testSharingErr, now)
	active := func(string) bool { return false }
	inactive := func(string) bool { return true }

	// A skipped path, despite successful scan at a wider prefix, is not
	// completed without an explicit absence/exclusion check.
	s := q.snapshot()
	if got := q.complete(s, []string{"parent"}, active); len(got) != 0 {
		t.Fatal("skipped path marked as success:", got)
	}
	s.outcome(path, scanner.ScanOutcomeResolved)
	// A path may have emitted a result, but this is deliberately not a
	// queue update until the caller has finished committing the scan.
	if q.entries[path] == nil {
		t.Fatal("uncommitted outcome removed ticket")
	}
	if got := q.complete(s, []string{"unrelated"}, active); len(got) != 0 {
		t.Fatal("unrelated prefix removed ticket:", got)
	}
	s.failure(path)
	if got := q.complete(s, []string{"parent"}, inactive); len(got) != 0 {
		t.Fatal("repeated error removed ticket:", got)
	}
	s = q.snapshot()
	s.failure("parent")
	if got := q.complete(s, []string{"parent"}, inactive); len(got) != 0 {
		t.Fatal("ancestor error removed ticket:", got)
	}
	s = q.snapshot()
	s.outcome(path, scanner.ScanOutcomeMissing)
	if got := q.complete(s, nil, active); len(got) != 0 {
		t.Fatal("unconfirmed deletion removed ticket:", got)
	}
	if got := q.complete(s, nil, inactive); !reflect.DeepEqual(got, []string{path}) {
		t.Fatal("confirmed absence not completed:", got)
	}
	if !q.next().IsZero() {
		t.Fatal("resolved queue still has a deadline")
	}

	q.remember(path, testSharingErr, now)
	s = q.snapshot()
	s.outcome(path, scanner.ScanOutcomeResolved)
	if got := q.complete(s, nil, active); !reflect.DeepEqual(got, []string{path}) {
		t.Fatal("committed or explicitly unchanged outcome not completed:", got)
	}
}

func TestSharingRetryQueueOverflow(t *testing.T) {
	var q sharingRetryQueue
	now := time.Unix(1234, 0)
	q.remember("first", testSharingErr, now)
	old := q.snapshot()
	for i := range maxSharingRetryPaths {
		q.remember(fmt.Sprintf("busy-%03d.tib", i), testSharingErr, now.Add(time.Second))
	}
	if len(q.entries) != 1 || q.entries["."] == nil || !q.next().Equal(now.Add(firstSharingRetry)) {
		t.Fatalf("overflow did not preserve a bounded aggregate: %v", q.entries)
	}
	old.outcome("first", scanner.ScanOutcomeResolved)
	if got := q.complete(old, nil, func(string) bool { return true }); len(got) != 0 {
		t.Fatal("stale snapshot removed replacement:", got)
	}
	s := q.snapshot()
	s.outcome("", scanner.ScanOutcomeFullWalk)
	s.failure("blocked.tib")
	if got := q.complete(s, nil, nil); len(got) != 0 {
		t.Fatal("partially completed full walk removed aggregate:", got)
	}
	s = q.snapshot()
	if got := q.complete(s, nil, nil); len(got) != 0 {
		t.Fatal("no explicit full walk marker:", got)
	}
	s.outcome("", scanner.ScanOutcomeFullWalk)
	if got := q.complete(s, []string{"unrelated"}, nil); len(got) != 0 {
		t.Fatal("partial scope removed aggregate:", got)
	}
	if got := q.complete(s, nil, nil); !reflect.DeepEqual(got, []string{"."}) {
		t.Fatal("successful full walk did not complete aggregate:", got)
	}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	if c := q.timerChannel(timer, now); c != nil {
		t.Fatal("empty queue should disable its timer")
	}
}

func TestSharingRetryQueueNonNFC(t *testing.T) {
	var q sharingRetryQueue
	name := "e\u0301.tib"
	now := time.Unix(1234, 0)
	q.remember(name, testSharingErr, now)
	if q.entries["."] == nil || len(q.entries) != 1 {
		t.Fatal("non-NFC path requires aggregate retry")
	}
	s := q.snapshot()
	s.outcome("", scanner.ScanOutcomeFullWalk)
	s.failure("é.tib")
	if len(q.complete(s, nil, func(string) bool { return true })) != 0 {
		t.Fatal("normalization alone did not commit the new name")
	}
	s = q.snapshot()
	s.outcome("", scanner.ScanOutcomeFullWalk)
	if len(q.complete(s, nil, nil)) != 1 {
		t.Fatal("successful full scan did not resolve aggregate")
	}
}
