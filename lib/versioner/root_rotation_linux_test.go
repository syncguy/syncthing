// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build linux

package versioner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
)

func TestAudit136TrashcanRootRotation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		delay  string
		rotate bool
	}{
		{"production-lifetime", "15s", true},
		{"no-cache-control", "0s", true},
		{"unchanged-root-control", "15s", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Retain the exact baseline stimuli; fixed code has no cached mode.
			t.Setenv("ST_TEST_ROOT_CLOSE_DELAY", tc.delay)
			base := t.TempDir()
			path := filepath.Join(base, "archive")
			if err := os.Mkdir(path, 0o755); err != nil {
				t.Fatal(err)
			}
			v := newTrashcan(config.FolderConfiguration{
				FilesystemType: config.FilesystemTypeBasic,
				Path:           base,
				Versioning: config.VersioningConfiguration{
					FSType: config.FilesystemTypeBasic,
					FSPath: path,
					Params: map[string]string{"cleanoutDays": "7"},
				},
			}).(*trashcan)
			fresh := time.Now()
			expired := fresh.Add(-8 * 24 * time.Hour)
			writeFile(t, v.versionsFs, "file", "fresh A")
			if err := v.versionsFs.Chtimes("file", fresh, fresh); err != nil {
				t.Fatal(err)
			}
			old := filepath.Join(base, "old")
			if tc.rotate {
				if err := os.Rename(path, old); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			target := filepath.Join(path, "file")
			if err := os.WriteFile(target, []byte("expired B"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(target, expired, expired); err != nil {
				t.Fatal(err)
			}
			err := v.Clean(context.Background())
			if tc.rotate {
				b, readErr := os.ReadFile(filepath.Join(old, "file"))
				if readErr != nil || string(b) != "fresh A" {
					t.Errorf("fresh A lost after rotation: %q %v", b, readErr)
				}
			}
			if err == nil {
				if _, err := os.Stat(target); !os.IsNotExist(err) {
					t.Errorf("expired target not removed: %v", err)
				}
			} else if !tc.rotate {
				t.Fatal(err)
			} else if b, readErr := os.ReadFile(target); readErr != nil || string(b) != "expired B" {
				t.Errorf("failed cleanup mutated B: %q %v", b, readErr)
			}
		})
	}
}

func TestAudit136ArchiveRootDescriptors(t *testing.T) {
	t.Setenv("ST_TEST_ROOT_CLOSE_DELAY", "15s")
	base := t.TempDir()
	v := newTrashcan(config.FolderConfiguration{
		FilesystemType: config.FilesystemTypeBasic,
		Path:           base,
		Versioning: config.VersioningConfiguration{
			FSType: config.FilesystemTypeBasic,
			FSPath: filepath.Join(base, ".stversions"),
		},
	}).(*trashcan)
	for i := 0; i < 64; i++ {
		name := fmt.Sprintf("file-%d", i)
		writeFile(t, v.folderFs, name, "payload")
		if err := v.Archive(name); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err == nil && (target == base || target == filepath.Join(base, ".stversions")) {
			count++
		}
	}
	t.Logf("root descriptors after 64 archives: %d", count)
	if count != 0 {
		t.Errorf("idle per-archive roots retained: %d", count)
	}
}
