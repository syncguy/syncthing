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

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

var errAudit138Metadata = errors.New("injected unavailable metadata identity")

type audit138MetadataFS struct {
	fs.Filesystem
	name   string
	probes int
}

func (f *audit138MetadataFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if name == f.name && flags&fs.OptMetadata != 0 {
		f.probes++
		return nil, errAudit138Metadata
	}
	return f.Filesystem.OpenFile(name, flags, mode)
}

func TestAudit138CommonRootIncompleteIdentity(t *testing.T) {
	for _, missing := range []string{"source-parent", "destination-parent", "source-file", "none"} {
		t.Run(missing, func(t *testing.T) {
			base := t.TempDir()
			srcPath, dstPath := filepath.Join(base, "source"), filepath.Join(base, "destination")
			for _, path := range []string{srcPath, dstPath} {
				if err := os.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			src := fs.NewFilesystem(fs.FilesystemTypeBasic, srcPath)
			dst := fs.NewFilesystem(fs.FilesystemTypeBasic, dstPath)
			putCoordinationFile(t, src, "file", "fixture")
			var injected *audit138MetadataFS
			switch missing {
			case "source-parent":
				injected = &audit138MetadataFS{Filesystem: src, name: "."}
				src = injected
			case "destination-parent":
				injected = &audit138MetadataFS{Filesystem: dst, name: "."}
				dst = injected
			case "source-file":
				injected = &audit138MetadataFS{Filesystem: src, name: "file"}
				src = injected
			}
			sentinel := errors.New("reject before copy")
			copies := 0
			err := osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, src, dst, "file", "archive", func(size int64) error {
				copies++
				if size != int64(len("fixture")) {
					t.Errorf("copy size: %d", size)
				}
				return sentinel
			})
			if injected == nil {
				if err != nil || copies != 0 {
					t.Fatalf("complete identity did not use native rename: %v, beforeCopy=%d", err, copies)
				}
				if _, err := os.Stat(filepath.Join(srcPath, "file")); !os.IsNotExist(err) {
					t.Errorf("native rename did not consume source: %v", err)
				}
				if got, err := os.ReadFile(filepath.Join(dstPath, "archive")); err != nil || string(got) != "fixture" {
					t.Errorf("native rename destination: %q %v", got, err)
				}
				return
			}
			t.Logf("metadata failures=%d beforeCopy=%d result=%v", injected.probes, copies, err)
			if injected.probes < 2 {
				t.Errorf("identity must be unavailable in both resource collections, got %d probes", injected.probes)
			}
			if !errors.Is(err, sentinel) || copies != 1 {
				t.Errorf("incomplete identity bypassed checked copy: %v, beforeCopy=%d", err, copies)
			}
			if got, err := os.ReadFile(filepath.Join(srcPath, "file")); err != nil || string(got) != "fixture" {
				t.Errorf("source not retained after rejected copy: %q %v", got, err)
			}
			if _, err := os.Stat(filepath.Join(dstPath, "archive")); !os.IsNotExist(err) {
				t.Errorf("destination changed despite rejected copy: %v", err)
			}
		})
	}
}
