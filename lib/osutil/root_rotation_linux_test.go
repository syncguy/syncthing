// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build linux

package osutil_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

func TestAudit136NoReplaceRootRotation(t *testing.T) {
	t.Setenv("ST_TEST_ROOT_CLOSE_DELAY", "15s")
	base := t.TempDir()
	path := filepath.Join(base, "active")
	old := filepath.Join(base, "old")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	f := fs.NewFilesystem(fs.FilesystemTypeBasic, path)
	putCoordinationFile(t, f, "source", "source A")
	putCoordinationFile(t, f, "archive", "occupied A")
	now := time.Now()
	if err := f.Chtimes("source", now, now); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "source"), []byte("source B"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, f, f, "source", "archive")
	for name, expected := range map[string]string{"source": "source A", "archive": "occupied A"} {
		b, readErr := os.ReadFile(filepath.Join(old, name))
		if readErr != nil || string(b) != expected {
			t.Errorf("A/%s changed: %q %v", name, b, readErr)
		}
	}
	if err == nil {
		b, err := os.ReadFile(filepath.Join(path, "archive"))
		if err != nil || string(b) != "source B" {
			t.Fatalf("B not moved: %q %v", b, err)
		}
	} else {
		b, readErr := os.ReadFile(filepath.Join(path, "source"))
		if readErr != nil || string(b) != "source B" {
			t.Fatalf("failed rename changed B/source: %q %v", b, readErr)
		}
		if _, err := os.Stat(filepath.Join(path, "archive")); !os.IsNotExist(err) {
			t.Fatalf("failed rename created B/archive: %v", err)
		}
	}
	if err := os.WriteFile(filepath.Join(path, "source"), []byte("new source B"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "archive"), []byte("occupied B"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, f, f, "source", "archive"); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("expected ErrExist, got %v", err)
	}
	for name, expected := range map[string]string{"source": "new source B", "archive": "occupied B"} {
		b, err := os.ReadFile(filepath.Join(path, name))
		if err != nil || string(b) != expected {
			t.Errorf("B/%s changed: %q %v", name, b, err)
		}
	}
}
