// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"bytes"
	"io"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
)

func TestReplacementArchiveRollback(t *testing.T) {
	for _, mode := range []string{"rollback", "commit", "new-destination"} {
		t.Run(mode, func(t *testing.T) {
			root := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			archive := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			old := []byte("old image")
			if err := fs.WriteFile(root, "image", old, 0o600); err != nil {
				t.Fatal(err)
			}
			v := simple{folderFs: root, versionsFs: archive, keep: 5}
			finish, err := ArchiveForReplacement(v, "image")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := root.Lstat("image"); !fs.IsNotExist(err) {
				t.Fatal("old image not archived")
			}
			if mode == "new-destination" {
				if err := fs.WriteFile(root, "image", []byte("new"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			err = finish(mode == "commit")
			if (err != nil) != (mode == "new-destination") {
				t.Fatalf("finish: %v", err)
			}
			versions := findAllVersions(archive, "image")
			read := func(ffs fs.Filesystem, name string) []byte {
				fd, err := ffs.Open(name)
				if err != nil {
					t.Fatal(err)
				}
				defer fd.Close()
				data, err := io.ReadAll(fd)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			if mode == "rollback" {
				if len(versions) != 0 || !bytes.Equal(read(root, "image"), old) {
					t.Fatal("old image not restored")
				}
			} else {
				if len(versions) != 1 || !bytes.Equal(read(archive, versions[0]), old) {
					t.Fatal("archive not preserved")
				}
				if mode == "new-destination" && !bytes.Equal(read(root, "image"), []byte("new")) {
					t.Fatal("new destination overwritten")
				}
			}
		})
	}
}
