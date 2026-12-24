// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package osutil_test

import (
	"errors"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

func TestRenameCoordinationRC4NoReplaceDestinationChange(t *testing.T) {
	for _, action := range []string{"replace", "vanish", "shorten"} {
		t.Run(action, func(t *testing.T) {
			src, dst := coordinationFS(), basicCoordinationFS(t)
			putCoordinationFile(t, src, "source", "old content")
			reserve := 0
			err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, src, &destinationAfterCloseFS{Filesystem: dst, action: action}, "source", "archive", func(size int64) error {
				if size != 11 {
					t.Fatalf("reserve size: %d", size)
				}
				reserve++
				return nil
			})
			if err == nil || reserve != 1 {
				t.Fatalf("unexpected result: %v reserve=%d", err, reserve)
			}
			checkCoordinationFile(t, src, "source", "old content")
			if action == "replace" {
				checkCoordinationFile(t, dst, "archive", "replacement")
				checkCoordinationFile(t, dst, "held-copy", "old content")
			} else if action == "vanish" {
				checkCoordinationMissing(t, dst, "archive")
			} else {
				checkCoordinationFile(t, dst, "archive", "o")
			}
		})
	}
}

func TestRenameCoordinationRC4NoReplaceOccupiedAndRecorded(t *testing.T) {
	src, dst := coordinationFS(), coordinationFS()
	putCoordinationFile(t, src, "source", "old content")
	putCoordinationFile(t, dst, "archive", "occupied")
	err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, src, dst, "source", "archive")
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("expected ErrExist: %v", err)
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "archive", "occupied")

	reserved, recorded := false, false
	err = osutil.CopyNoReplaceRecorded(fs.CopyRangeMethodStandard, src, dst, "source", "recorded", func(info fs.FileInfo) error {
		if !reserved || info.Size() != 0 {
			t.Fatal("recording must follow reservation and precede writes")
		}
		recorded = true
		return nil
	}, func(size int64) error {
		if size != 11 {
			t.Fatal("wrong reservation")
		}
		reserved = true
		return nil
	})
	if err != nil || !recorded {
		t.Fatalf("recorded copy failed: %v", err)
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "recorded", "old content")
}

func TestRenameCoordinationRC4NoReplaceSourceChange(t *testing.T) {
	src, dst := basicCoordinationFS(t), coordinationFS()
	putCoordinationFile(t, src, "source", "old content")
	err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, &replaceSourceFS{src}, dst, "source", "archive")
	if err == nil {
		t.Fatal("source substitution was not detected")
	}
	checkCoordinationFile(t, src, "source", "replacement")
	checkCoordinationFile(t, src, "held-original", "old content")
	checkCoordinationFile(t, dst, "archive", "old content")
}
