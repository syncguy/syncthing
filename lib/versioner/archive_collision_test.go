// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
)

func TestReplacementArchiveSameSecond(t *testing.T) {
	for _, mode := range []string{"tagged", "trashcan"} {
		t.Run(mode, func(t *testing.T) {
			root := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			archive := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			first, second := []byte("first image"), []byte("second image")
			now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.Local)
			tagger := TagFilename
			if mode == "trashcan" {
				tagger = func(name, _ string) string { return name }
			}
			const name = "image"
			firstName := tagger(name, now.Format(TimeFormat))
			write := func(data []byte) {
				t.Helper()
				if err := fs.WriteFile(root, name, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			check := func(ffs fs.Filesystem, path string, want []byte) {
				t.Helper()
				fd, err := ffs.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(fd)
				if err := errors.Join(err, fd.Close()); err != nil {
					t.Fatal(err)
				}
				if sha256.Sum256(got) != sha256.Sum256(want) {
					t.Fatalf("wrong archived bytes at %s", path)
				}
			}
			write(first)
			finish, err := prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, tagger, nil, now)
			if err != nil {
				t.Fatal(err)
			}
			if err := finish(true); err != nil {
				t.Fatal(err)
			}
			before, err := archive.Lstat(firstName)
			if err != nil {
				t.Fatal(err)
			}
			write(second)
			finish, err = prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, tagger, nil, now)
			if mode == "trashcan" {
				if err != nil {
					t.Fatal(err)
				}
				if err := finish(true); err != nil {
					t.Fatal(err)
				}
				check(archive, firstName, second)
				return
			}
			if !errors.Is(err, fs.ErrExist) || finish != nil {
				t.Fatalf("same-second collision was not refused: %v", err)
			}
			check(root, name, second)
			check(archive, firstName, first)
			after, err := archive.Lstat(firstName)
			if err != nil || !before.ModTime().Equal(after.ModTime()) || !archive.SameFile(before, after) {
				t.Fatalf("occupied archive modified: %v", err)
			}
			next := now.Add(time.Second)
			finish, err = prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, tagger, nil, next)
			if err != nil {
				t.Fatal(err)
			}
			if err := finish(false); err != nil {
				t.Fatal(err)
			}
			check(root, name, second)
			check(archive, firstName, first)
			if _, err := archive.Lstat(tagger(name, next.Format(TimeFormat))); !fs.IsNotExist(err) {
				t.Fatalf("rolled-back version remains: %v", err)
			}
		})
	}
}
