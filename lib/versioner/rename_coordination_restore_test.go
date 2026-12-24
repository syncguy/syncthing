// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/rand"
)

var errArchiveRestoreMode = errors.New("injected archive directory restore failure")
var errArchiveRemoveSource = errors.New("injected archive source removal failure")

type archiveModeFaultFS struct {
	fs.Filesystem
	prepared, failed, failRemove bool
}

func (f *archiveModeFaultFS) Chmod(name string, mode fs.FileMode) error {
	if name == "." {
		if mode&0o200 != 0 {
			f.prepared = true
		} else if f.prepared {
			f.failed = true
			return errArchiveRestoreMode
		}
	}
	return f.Filesystem.Chmod(name, mode)
}

func (f *archiveModeFaultFS) Remove(name string) error {
	if f.failRemove && name == "source" {
		return errArchiveRemoveSource
	}
	return f.Filesystem.Remove(name)
}

type archiveModeLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *archiveModeLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *archiveModeLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestRenameCoordinationArchiveRestoreModeFailure(t *testing.T) {
	for _, tc := range []struct {
		name, archive string
		failRemove    bool
	}{
		{"trash-success", "source", false},
		{"tagged-success", "source~20261224-120000", false},
		{"trash-remove-failure", "source", true},
		{"tagged-remove-failure", "source~20261224-120000", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
			dst := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
			if err := fs.WriteFile(src, "source", []byte("old image"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := src.Chmod(".", 0o555); err != nil {
				t.Fatal(err)
			}
			wrapped := &archiveModeFaultFS{Filesystem: src, failRemove: tc.failRemove}
			var logs archiveModeLog
			prior := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			defer slog.SetDefault(prior)
			err := archiveFile(fs.CopyRangeMethodStandard, wrapped, dst, "source", func(_, _ string) string { return tc.archive })
			if !wrapped.prepared || !wrapped.failed {
				t.Fatal("did not exercise failed restoration")
			}
			if !strings.Contains(logs.String(), errArchiveRestoreMode.Error()) {
				t.Fatal("permission restoration failure was not logged")
			}
			if tc.failRemove {
				if !errors.Is(err, errArchiveRemoveSource) || !errors.Is(err, errArchiveRestoreMode) {
					t.Fatalf("both operation and restoration errors required: %v", err)
				}
			} else if err != nil {
				t.Fatalf("successful archive should not become a failed move: %v", err)
			}
			dir, err := src.Stat(".")
			if err != nil || dir.Mode()&0o200 == 0 {
				t.Fatalf("injected restoration failure should leave parent writable: %v", err)
			}
			fd, err := dst.Open(tc.archive)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(fd)
			closeErr := fd.Close()
			if err != nil || closeErr != nil || string(data) != "old image" {
				t.Fatalf("archive mismatch: %q, %v, %v", data, err, closeErr)
			}
			if tc.failRemove {
				fd, err := src.Open("source")
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(fd)
				closeErr := fd.Close()
				if err != nil || closeErr != nil || string(data) != "old image" {
					t.Fatalf("source mismatch: %q, %v, %v", data, err, closeErr)
				}
			} else if _, err := src.Lstat("source"); !fs.IsNotExist(err) {
				t.Fatalf("source survived successful archive: %v", err)
			}
			t.Log("archive outcome, source preservation, directory mode and restore warning verified")
		})
	}
}
