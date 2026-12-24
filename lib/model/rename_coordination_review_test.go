// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/rand"
	"github.com/syncthing/syncthing/lib/scanner"
)

type heldCoordinationArchiveFS struct {
	fs.Filesystem
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldCoordinationArchiveFS) Open(name string) (fs.File, error) {
	if name == "source" {
		f.once.Do(func() { close(f.entered) })
		<-f.release
	}
	return f.Filesystem.Open(name)
}

func TestRenameCoordinationRC4InstallWhileArchiveHeld(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	f.DisableFsync = true
	src := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
	dst := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
	writeFile(t, src, "source", []byte("old archive"))
	held := &heldCoordinationArchiveFS{Filesystem: src, entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(held.release) }) }
	defer release()
	archiveDone := make(chan error, 1)
	go func() {
		archiveDone <- osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, held, dst, "source", "archive")
	}()
	select {
	case <-held.entered:
	case err := <-archiveDone:
		t.Fatalf("archive did not reach copy barrier: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("archive did not reach barrier")
	}

	name, data := "target", "installed contents"
	temp := fs.TempName(name)
	writeFile(t, f.mtimefs, temp, []byte(data))
	info, err := f.mtimefs.Stat(temp)
	must(t, err)
	file, err := scanner.CreateFileInfo(info, temp, f.mtimefs, false, false, config.XattrFilter{})
	must(t, err)
	file.Name = name
	file.Version = protocol.Vector{}.Update(device1.Short())
	file.ModifiedS = 1700000000
	file.ModifiedNs = 0

	dbUpdateChan := make(chan dbUpdateJob, 1)
	scanChan := make(chan string, 1)
	installed := make(chan error, 1)
	go func() { installed <- f.performFinish(file, protocol.FileInfo{}, false, temp, dbUpdateChan, scanChan) }()
	select {
	case err := <-installed:
		must(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("ordinary RC4 installation waited for independent archive")
	}
	close(dbUpdateChan)
	changed, err := f.dbUpdaterRoutine(dbUpdateChan, scanChan, func() {})
	must(t, err)
	if changed != 1 {
		t.Fatalf("index updates: %d", changed)
	}
	indexed, ok, err := m.sdb.GetDeviceFile(f.ID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || indexed.IsDeleted() || indexed.Size != int64(len(data)) || !indexed.ModTime().Equal(file.ModTime()) {
		t.Fatalf("index does not match installed file: %v", indexed)
	}
	fd, err := f.mtimefs.Open(name)
	must(t, err)
	actual, err := io.ReadAll(fd)
	must(t, err)
	must(t, fd.Close())
	if string(actual) != data {
		t.Fatalf("installed bytes: %q", actual)
	}
	if _, err := f.mtimefs.Lstat(temp); !fs.IsNotExist(err) {
		t.Fatalf("temporary name survived: %v", err)
	}
	t.Log("ordinary RC4 installation and SQLite index commit completed while archive held")
	release()
	select {
	case err := <-archiveDone:
		must(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("archive failed to complete after release")
	}
}
