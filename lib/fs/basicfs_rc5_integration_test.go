// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import (
	"errors"
	"os"
	"runtime"
	"testing"
)

func TestBasicRC5MetadataIdentity(t *testing.T) {
	f := NewFilesystem(FilesystemTypeBasic, t.TempDir())
	file, err := f.Create("source")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("source data")); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if bad, err := f.OpenFile("source", OptMetadata|OptFollow|OptWriteOnly, 0); !errors.Is(err, os.ErrInvalid) {
		if bad != nil {
			bad.Close()
		}
		t.Fatalf("invalid metadata open: %v", err)
	}
	meta, err := f.OpenFile("source", OptMetadata|OptFollow|OptReadOnly, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()
	before, err := meta.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		// The metadata-only handle must not request data access.
		if n, err := meta.Read(make([]byte, 1)); n != 0 || err == nil {
			t.Fatalf("metadata handle allowed data read: %d %v", n, err)
		}
	}
	if err := f.Rename("source", "destination"); err != nil {
		t.Fatalf("metadata handle prevented rename: %v", err)
	}
	after, err := meta.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !f.SameFile(before, after) {
		t.Fatal("rename changed metadata handle identity")
	}
	if got, err := f.Stat("destination"); err != nil || !f.SameFile(after, got) {
		t.Fatalf("destination must be the same object: %v", err)
	}
}

func TestBasicRC5UsagePath(t *testing.T) {
	f := NewFilesystem(FilesystemTypeBasic, t.TempDir())
	if err := f.Mkdir("nested", 0o777); err != nil {
		t.Fatal(err)
	}
	if usage, err := f.Usage("nested"); err != nil || usage.Total == 0 {
		t.Fatalf("capacity at nested destination: %+v %v", usage, err)
	}
	if _, err := f.Usage(".."); err == nil {
		t.Fatal("path-specific Usage must reject paths outside the folder")
	}
}
