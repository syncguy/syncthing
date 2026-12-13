// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"testing"
	"time"
)

func TestRollingPolicyP1(t *testing.T) {
	const gib = int64(1 << 30)
	makeOffer := func(serial uint64, e, s, target int64) rollingPolicyOffer {
		return rollingPolicyOffer{serial: serial, eligibleBytes: e, scanBytes: s, targetBytes: target}
	}
	a := makeOffer(1, 15*gib, 30*gib, 30*gib)
	b := makeOffer(2, 100<<20, 30*gib, 30*gib)
	if _, ok := rollingPolicyValue(b); ok {
		t.Fatal("almost completed offer was admitted")
	}
	if got := selectRollingOffer([]rollingPolicyOffer{b, a}, ""); got != 1 {
		t.Fatalf("best offer index = %d", got)
	}
	short := makeOffer(3, 8*gib, 8*gib, 16*gib)
	long := makeOffer(4, 8*gib, 32*gib, 16*gib)
	if got := selectRollingOffer([]rollingPolicyOffer{long, short}, ""); got != 1 {
		t.Fatalf("short scan preference = %d", got)
	}
	if _, ok := rollingPolicyValue(makeOffer(5, gib, 2*gib, 100*gib)); !ok {
		t.Fatal("short source should survive small target ratio")
	}
	if got := selectRollingOffer([]rollingPolicyOffer{{}, b}, ""); got != -1 {
		t.Fatalf("invalid offers selected: %d", got)
	}
}

func TestRollingPolicyFairness(t *testing.T) {
	const gib = int64(1 << 30)
	base := rollingPolicyOffer{folder: "A", serial: 1, targetBytes: 30 * gib, eligibleBytes: 15 * gib, scanBytes: 30 * gib}
	near := base
	near.folder, near.serial, near.eligibleBytes = "B", 2, base.eligibleBytes-(100<<20)
	far := base
	far.folder, far.serial, far.eligibleBytes = "C", 3, base.eligibleBytes-gib
	for _, offers := range [][]rollingPolicyOffer{{base, near, far}, {far, near, base}, {near, base, far}} {
		got := selectRollingOffer(offers, "A")
		if got < 0 || offers[got].folder != "B" {
			t.Fatalf("near-max folder preference: %d", got)
		}
	}
	far.missedTurns, near.missedTurns = 3, 3
	far.offeredAt, near.offeredAt = time.Unix(1, 0), time.Unix(2, 0)
	if got := selectRollingOffer([]rollingPolicyOffer{base, near, far}, "C"); got != 2 {
		t.Fatalf("oldest urgent offer: %d", got)
	}
	near = base
	near.serial, near.bumped = 2, true
	if got := selectRollingOffer([]rollingPolicyOffer{base, near}, ""); got != 1 {
		t.Fatalf("bumped tie: %d", got)
	}
}
