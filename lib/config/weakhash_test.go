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
		want := typ != FolderTypeReceiveEncrypted
		if cfg.WeakHashEnabled(1<<20) != want {
			t.Fatalf("wrong threshold behavior for %v", typ)
		}
	}
}
