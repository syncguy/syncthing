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
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
)

// Force the production copy fallback between real rooted filesystems,
// without needing a second physical volume on the CI runner.
type archiveCapacityFS struct {
	fs.Filesystem
	typ      fs.FilesystemType
	usage    fs.Usage
	usageErr error
	queries  []string
	creates  int
}

func (f *archiveCapacityFS) Type() fs.FilesystemType { return f.typ }

func (f *archiveCapacityFS) Usage(name string) (fs.Usage, error) {
	f.queries = append(f.queries, name)
	return f.usage, f.usageErr
}

func (f *archiveCapacityFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if flags&fs.OptCreate != 0 {
		f.creates++
	}
	return f.Filesystem.OpenFile(name, flags, mode)
}

func TestReplacementArchiveCopyReserve(t *testing.T) {
	for _, mode := range []string{"bytes", "percentage", "usage-error"} {
		t.Run(mode, func(t *testing.T) {
			root := &archiveCapacityFS{Filesystem: fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()), typ: fs.FilesystemTypeBasic, usage: fs.Usage{Free: 100, Total: 200}}
			archive := &archiveCapacityFS{Filesystem: fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()), typ: fs.FilesystemTypeFake, usage: fs.Usage{Free: 100, Total: 200}}
			reserve := config.Size{Value: 80}
			if mode == "percentage" {
				reserve = config.Size{Value: 40, Unit: "%"}
			}
			if mode == "usage-error" {
				archive.usageErr = errors.New("injected volume Usage failure")
			}
			name := filepath.Join("sub", "image")
			payload := bytes.Repeat([]byte{0x5a}, 40)
			if err := root.MkdirAll("sub", 0o700); err != nil {
				t.Fatal(err)
			}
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
			prepare := func() (func(bool) error, error) {
				return prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, TagFilename, nil, now, reserve)
			}
			finish, err := prepare()
			if err == nil || finish != nil || archive.creates != 0 || len(archive.queries) != 1 || archive.queries[0] != "sub" {
				t.Fatalf("copy not blocked before create: err=%v creates=%d usage=%v", err, archive.creates, archive.queries)
			}
			check(root, name)
			if _, err := archive.Lstat(tag); !fs.IsNotExist(err) {
				t.Fatalf("failed preflight created archive: %v", err)
			}
			archive.usage.Free = 120
			archive.usageErr = nil
			finish, err = prepare()
			if err != nil {
				t.Fatal(err)
			}
			check(archive, tag)
			if _, err := root.Lstat(name); !fs.IsNotExist(err) {
				t.Fatal("source not removed after verified copy")
			}
			// Rollback needs space on the original volume, not the archive.
			creates := root.creates
			if err := finish(false); err == nil || root.creates != creates {
				t.Fatalf("rollback did not refuse insufficient reserve: %v", err)
			}
			check(archive, tag)
			if _, err := root.Lstat(name); !fs.IsNotExist(err) {
				t.Fatal("failed rollback created destination")
			}
			root.usage.Free = 120
			if err := finish(false); err != nil {
				t.Fatal(err)
			}
			check(root, name)
			if _, err := archive.Lstat(tag); !fs.IsNotExist(err) {
				t.Fatal("completed rollback retained archive")
			}
		})
	}
}
