// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build !windows

package scanner

import (
	"syscall"
	"testing"
)

func TestScanSharingViolationClassification(t *testing.T) {
	if IsSharingViolation(nil) || IsSharingViolation(syscall.EPIPE) {
		t.Fatal("the Windows sharing-violation policy must not apply on other platforms")
	}
}
