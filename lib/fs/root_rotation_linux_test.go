// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build linux

package fs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAudit136OverlappingRootRotation(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "active")
	old := filepath.Join(base, "old")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "file"), []byte("fresh A"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := newBasicFilesystem(path)
	err := f.withOSRoot(func(root filesystemRoot) error {
		if err := os.Rename(path, old); err != nil {
			return err
		}
		if err := os.Mkdir(path, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(path, "file"), []byte("expired B"), 0o600); err != nil {
			return err
		}
		// Another operation overlaps the lifetime of an already open root.
		// It must resolve the *current* configured path, not borrow A.
		if err := f.Remove("file"); err != nil {
			return err
		}
		_, err := root.Lstat("file")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(old, "file")); err != nil || string(got) != "fresh A" {
		t.Fatalf("old root was mutated: %q %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(path, "file")); !os.IsNotExist(err) {
		t.Fatalf("new root was not mutated: %v", err)
	}
}

func BenchmarkAudit136RootOperation(b *testing.B) {
	path := b.TempDir()
	if err := os.WriteFile(filepath.Join(path, "file"), nil, 0o600); err != nil {
		b.Fatal(err)
	}
	f := newBasicFilesystem(path)
	b.Run("per-operation", func(b *testing.B) {
		for b.Loop() {
			if err := f.withOSRoot(func(root filesystemRoot) error {
				_, err := root.Lstat("file")
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("held-root-reference", func(b *testing.B) {
		root, err := os.OpenRoot(path)
		if err != nil {
			b.Fatal(err)
		}
		defer root.Close()
		for b.Loop() {
			if _, err := root.Lstat("file"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
