// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package scanner

import (
	"fmt"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func TestScanSharingViolationClassification(t *testing.T) {
	for _, test := range []struct {
		err  error
		want bool
	}{
		{windows.ERROR_SHARING_VIOLATION, true},
		{windows.ERROR_ACCESS_DENIED, false},
		{windows.ERROR_LOCK_VIOLATION, false},
		{windows.ERROR_FILE_NOT_FOUND, false},
	} {
		err := fmt.Errorf("scanning: %w", &os.PathError{Op: "statat", Path: "busy.tib", Err: test.err})
		if got := IsSharingViolation(err); got != test.want {
			t.Errorf("%v: got %v, want %v", err, got, test.want)
		}
	}
	if IsSharingViolation(nil) {
		t.Fatal("nil is not a sharing violation")
	}
}
