// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package config

import "testing"

func TestWeakHashThreshold(t *testing.T) {
	for _, typ := range []FolderType{FolderTypeSendOnly, FolderTypeSendReceive, FolderTypeReceiveOnly, FolderTypeReceiveEncrypted} {
		cfg := FolderConfiguration{Type: typ}
		if cfg.WeakHashEnabled(1 << 30) {
			t.Fatal("default must be disabled")
		}
		cfg.WeakHashMinSizeMiB = 1
		if cfg.WeakHashEnabled((1 << 20) - 1) {
			t.Fatal("enabled below threshold")
		}
		want := typ == FolderTypeSendReceive || typ == FolderTypeReceiveOnly
		if cfg.WeakHashEnabled(1<<20) != want {
			t.Fatalf("wrong threshold behavior for %v", typ)
		}
		if cfg.WeakHashEnabled(-1) {
			t.Fatal("negative file size must not enable search")
		}
		for _, threshold := range []int64{-1, 0, 1, 10240} {
			cfg.WeakHashMinSizeMiB = threshold
			if cfg.ComputeWeakHashes() != (typ != FolderTypeReceiveEncrypted) {
				t.Fatalf("wrong scan decision for %v at threshold %d", typ, threshold)
			}
			if threshold <= 0 && cfg.WeakHashEnabled(1<<40) {
				t.Fatal("nonpositive threshold must disable search")
			}
		}
	}
}
