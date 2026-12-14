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
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
)

// Unlike the fault-injection tests, exercise the native EXDEV branch
// without changing the filesystem type, URI, or Usage implementation.
func TestReplacementArchiveCrossVolume(t *testing.T) {
	unavailable := func(reason string) {
		t.Helper()
		if os.Getenv("ST_RC2_REQUIRE_CROSS_VOLUME") == "1" {
			t.Fatal(reason)
		}
		t.Skip(reason)
	}
	rootPath := t.TempDir()
	archivePath, err := os.MkdirTemp("/dev/shm", "syncthing-archive-test-")
	if err != nil {
		unavailable("tmpfs unavailable: " + err.Error())
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(archivePath); err != nil {
			t.Error(err)
		}
	})
	probe := filepath.Join(rootPath, "probe")
	if err := os.WriteFile(probe, []byte("probe"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(probe, filepath.Join(archivePath, "probe")); !errors.Is(err, syscall.EXDEV) {
		unavailable("native rename did not report EXDEV")
	}
	t.Log("native cross-filesystem rename confirmed EXDEV")
	root := fs.NewFilesystem(fs.FilesystemTypeBasic, rootPath)
	archive := fs.NewFilesystem(fs.FilesystemTypeBasic, archivePath)
	const name = "image"
	payload := bytes.Repeat([]byte("verified archive"), 4096)
	if err := fs.WriteFile(root, name, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Truncate(time.Second)
	tag := TagFilename(name, now.Format(TimeFormat))
	check := func(ffs fs.Filesystem, path string) {
		t.Helper()
		fd, err := ffs.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(fd)
		if err := errors.Join(err, fd.Close()); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("wrong contents at %s: %v", path, err)
		}
	}
	absent := func(ffs fs.Filesystem, path string) {
		t.Helper()
		if _, err := ffs.Lstat(path); !fs.IsNotExist(err) {
			t.Fatalf("expected absent %s: %v", path, err)
		}
	}
	usage, err := archive.Usage(".")
	if err != nil {
		t.Fatal(err)
	}
	if usage.Free < uint64(len(payload))+4096 {
		unavailable("insufficient tmpfs space for small fixture")
	}
	prepare := func(reserve config.Size) (func(bool) error, error) {
		return prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, TagFilename, nil, now, reserve)
	}
	// No artificial disk filling: set a reserve larger than the total
	// capacity of the actual destination filesystem.
	finish, err := prepare(config.Size{Value: float64(usage.Total) + 1})
	if err == nil || finish != nil || !strings.Contains(err.Error(), "archive destination reserve") {
		t.Fatalf("actual destination reserve was not enforced: %v", err)
	}
	check(root, name)
	absent(archive, tag)
	finish, err = prepare(config.Size{Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	check(archive, tag)
	absent(root, name)
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
	check(root, name)
	absent(archive, tag)
}
