// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/rand"
)

type heldArchiveOpen struct {
	fs.Filesystem
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldArchiveOpen) Open(name string) (fs.File, error) {
	if name == "source" {
		f.once.Do(func() { close(f.entered) })
		<-f.release
	}
	return f.Filesystem.Open(name)
}

func TestRenameCoordinationVersionerIndependent(t *testing.T) {
	for _, tagged := range []bool{false, true} {
		name := "trash"
		if tagged {
			name = "tagged"
		}
		t.Run(name, func(t *testing.T) { testRenameCoordinationVersionerIndependent(t, tagged) })
	}
}

func testRenameCoordinationVersionerIndependent(t *testing.T, tagged bool) {
	srcA := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	srcB := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	archiveA := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
	archiveB := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
	if err := fs.WriteFile(srcA, "source", []byte("old image A"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := fs.WriteFile(srcB, "source", []byte("old image B"), 0o600); err != nil {
		t.Fatal(err)
	}
	archiveName := "source"
	if tagged {
		archiveName = "source~20261224-120000"
	}
	tag := func(_, _ string) string { return archiveName }
	held := &heldArchiveOpen{Filesystem: srcA, entered: make(chan struct{}), release: make(chan struct{})}
	var released sync.Once
	release := func() { released.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	aDone, bDone := make(chan error, 1), make(chan error, 1)
	go func() {
		aDone <- archiveFile(fs.CopyRangeMethodStandard, held, archiveA, "source", tag)
	}()
	select {
	case <-held.entered:
	case err := <-aDone:
		t.Fatalf("A did not enter archive copy: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("A did not reach copy barrier")
	}
	go func() {
		bDone <- archiveFile(fs.CopyRangeMethodStandard, srcB, archiveB, "source", tag)
	}()
	select {
	case err := <-bDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("B did not complete while A was suspended")
	}
	t.Log("archiveFile B completed before archiveFile A released")
	release()
	select {
	case err := <-aDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("A did not complete after release")
	}
	for _, tc := range []struct {
		source, archive fs.Filesystem
		want            string
	}{
		{srcA, archiveA, "old image A"},
		{srcB, archiveB, "old image B"},
	} {
		if _, err := tc.source.Lstat("source"); !fs.IsNotExist(err) {
			t.Fatalf("source still exists: %v", err)
		}
		fd, err := tc.archive.Open(archiveName)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(fd)
		closeErr := fd.Close()
		if err != nil || closeErr != nil || string(data) != tc.want {
			t.Fatalf("archive data: got %q, read err=%v, close err=%v, want %q", data, err, closeErr, tc.want)
		}
	}
}
