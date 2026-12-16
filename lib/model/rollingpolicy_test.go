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

func TestRollingPolicyComparisonSameInput(t *testing.T) {
	const mib = int64(1 << 20)
	offers := []rollingPolicyOffer{
		{folder: "A", serial: 1, targetBytes: 1000 * mib, eligibleBytes: 10 * mib, scanBytes: 1000 * mib},
		{folder: "B", serial: 2, targetBytes: 1000 * mib, eligibleBytes: 10 * mib, scanBytes: 100 * mib},
		{folder: "C", serial: 3, targetBytes: 1000 * mib, eligibleBytes: 500 * mib, scanBytes: 1000 * mib},
	}
	// P0 accepts every valid offer. The 98% baseline ignores scan length.
	// P1 must retain B despite its small remaining target fraction.
	wantP1 := []bool{false, true, true}
	var p0, cutoff, p1 int
	for i, offer := range offers {
		p0++
		if 100*offer.eligibleBytes > 2*offer.targetBytes {
			cutoff++
		}
		value, ok := rollingPolicyValue(offer)
		if ok != wantP1[i] {
			t.Fatalf("folder=%s eligible=%t want=%t", offer.folder, ok, wantP1[i])
		}
		if ok {
			p1++
			e := float64(offer.eligibleBytes / mib)
			target := float64(offer.targetBytes / mib)
			scan := float64(offer.scanBytes / mib)
			want := 4*e/target + 2*min(e/scan, 1) + e/(e+1024)
			if delta := value - want; delta > 1e-12 || delta < -1e-12 {
				t.Fatalf("folder=%s score=%g want=%g", offer.folder, value, want)
			}
		}
	}
	if p0 != 3 || cutoff != 1 || p1 != 2 {
		t.Fatalf("P0=%d cutoff=%d P1=%d", p0, cutoff, p1)
	}
	if got := selectRollingOffer(offers, ""); got != 2 {
		t.Fatalf("P1 selected index %d, want C", got)
	}
	if got := selectRollingOffer(offers[:2], ""); got != 1 {
		t.Fatalf("P1 selected index %d, want B", got)
	}
	t.Logf("same inputs: P0 admitted=%d 98%% cutoff admitted=%d P1 admitted=%d; P1 retained short scan B", p0, cutoff, p1)
}

func TestRollingPolicyConfiguredRemainder(t *testing.T) {
	p := rollingPolicyOffer{targetBytes: 1000, eligibleBytes: 30, scanBytes: 1000, customThreshold: true, minRemainingPct: 4}
	if _, ok := rollingPolicyValue(p); ok {
		t.Fatal("3% remainder should be skipped at 4%")
	}
	p.minRemainingPct = 2
	if _, ok := rollingPolicyValue(p); !ok {
		t.Fatal("3% remainder should be searched at 2%")
	}
	p.minRemainingPct = 0
	if _, ok := rollingPolicyValue(p); !ok {
		t.Fatal("zero must disable the small remainder skip")
	}
	p.minRemainingPct = 4
	p.scanBytes = 400
	if _, ok := rollingPolicyValue(p); !ok {
		t.Fatal("second P1 condition must remain mandatory")
	}
}
