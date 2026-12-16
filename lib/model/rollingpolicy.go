// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import "time"

// rollingPolicyOffer is an immutable snapshot of an eligible producer's
// remaining work. Lifecycle, ownership and capacity are checked by the caller.
type rollingPolicyOffer struct {
	folder                                string
	serial                                uint64
	offeredAt                             time.Time
	missedTurns                           int
	bumped                                bool
	targetBytes, eligibleBytes, scanBytes int64
	minRemainingPct                       int
	customThreshold                       bool
}

// rollingPolicyValue implements P1 from design 016. The scan length must
// already be capped at the configured scan budget.
func rollingPolicyValue(p rollingPolicyOffer) (float64, bool) {
	if p.targetBytes <= 0 || p.scanBytes <= 0 || p.eligibleBytes <= 0 || p.eligibleBytes > p.targetBytes {
		return 0, false
	}
	e, t, s := float64(p.eligibleBytes), float64(p.targetBytes), float64(p.scanBytes)
	pct := 2
	if p.customThreshold {
		pct = p.minRemainingPct
	}
	if e/t <= float64(pct)/100 && e/s <= 0.05 {
		return 0, false
	}
	return 4*e/t + 2*min(e/s, 1) + e/(e+(1<<30)), true
}

// selectRollingOffer returns an index, or -1. The caller supplies only
// lifecycle-eligible snapshots, including any ready-only restriction.
// Find the overall maximum first: the folder preference is relative to it,
// never a non-transitive pairwise comparison of near-equal values.
func selectRollingOffer(offers []rollingPolicyOffer, lastFolder string) int {
	urgent, best := -1, -1
	var maximum float64
	for i, p := range offers {
		value, ok := rollingPolicyValue(p)
		if !ok {
			continue
		}
		if p.missedTurns >= 3 && (urgent < 0 || p.offeredAt.Before(offers[urgent].offeredAt) ||
			(p.offeredAt.Equal(offers[urgent].offeredAt) && p.serial < offers[urgent].serial)) {
			urgent = i
		}
		if best < 0 || value > maximum {
			best, maximum = i, value
		}
	}
	if urgent >= 0 {
		return urgent
	}
	if best < 0 {
		return -1
	}
	best = -1
	var bestValue float64
	for i, p := range offers {
		value, ok := rollingPolicyValue(p)
		if !ok || maximum-value > 0.1 {
			continue
		}
		if best < 0 || rollingOfferPrecedes(p, value, offers[best], bestValue, lastFolder) {
			best, bestValue = i, value
		}
	}
	return best
}

func rollingOfferPrecedes(p rollingPolicyOffer, pv float64, q rollingPolicyOffer, qv float64, lastFolder string) bool {
	if lastFolder != "" && (p.folder == lastFolder) != (q.folder == lastFolder) {
		return p.folder != lastFolder
	}
	if pv != qv {
		return pv > qv
	}
	if p.bumped != q.bumped {
		return p.bumped
	}
	if p.eligibleBytes != q.eligibleBytes {
		return p.eligibleBytes > q.eligibleBytes
	}
	return p.serial < q.serial
}
