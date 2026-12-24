// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

var errRestoreModeForTest = errors.New("injected permission restore failure")

type restoreModeFailureFS struct {
	fs.Filesystem
	prepared bool
	failed   bool
}

func (f *restoreModeFailureFS) Chmod(name string, mode fs.FileMode) error {
	if name == "." {
		if mode&0o200 != 0 {
			f.prepared = true
		} else if f.prepared && !f.failed {
			f.failed = true
			return errRestoreModeForTest
		}
	}
	return f.Filesystem.Chmod(name, mode)
}

type restoreModeLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *restoreModeLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *restoreModeLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// Test the actual puller finish entry and consume its index update against
// the model's SQLite database, with a deterministic filesystem chmod fault.
func TestRenameCoordinationFinishRestoreModeFailure(t *testing.T) {
	m, f := setupSendReceiveFolder(t)
	ffs := f.mtimefs
	f.DisableFsync = true
	defer func() { _ = ffs.Chmod(".", 0o700) }()
	wrapped := &restoreModeFailureFS{Filesystem: ffs}
	f.mtimefs = wrapped
	defer func() { f.mtimefs = ffs }()

	var logCapture restoreModeLog
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logCapture, nil)))
	defer slog.SetDefault(previous)

	finish := func(name, data string, readOnly bool) {
		t.Helper()
		temp := fs.TempName(name)
		writeFile(t, ffs, temp, []byte(data))
		info, err := ffs.Stat(temp)
		must(t, err)
		file, err := scanner.CreateFileInfo(info, temp, ffs, false, false, config.XattrFilter{})
		must(t, err)
		file.Name = name
		file.Version = protocol.Vector{}.Update(device1.Short())
		file.ModifiedS = time.Unix(1700000000, 0).Unix()
		file.ModifiedNs = 0
		if readOnly {
			must(t, ffs.Chmod(".", 0o555))
		}
		dbUpdateChan := make(chan dbUpdateJob, 1)
		scanChan := make(chan string, 1)
		err = f.performFinish(file, protocol.FileInfo{}, false, temp, dbUpdateChan, scanChan)
		if readOnly {
			if !wrapped.prepared || !wrapped.failed {
				t.Fatal("did not reach permission preparation and failing restoration")
			}
			dir, statErr := ffs.Stat(".")
			must(t, statErr)
			t.Logf("performFinish after rename and failed mode restoration: err=%v; pending index updates=%d; directory mode=%v", err, len(dbUpdateChan), dir.Mode())
			if dir.Mode()&0o200 == 0 {
				t.Fatal("injected restoration fault should leave directory writable")
			}
		}
		fd, openErr := ffs.Open(name)
		must(t, openErr)
		actual, readErr := io.ReadAll(fd)
		must(t, readErr)
		must(t, fd.Close())
		if string(actual) != data {
			t.Fatalf("unexpected installed content %q", actual)
		}
		if _, tmpErr := ffs.Lstat(temp); !fs.IsNotExist(tmpErr) {
			t.Fatalf("temporary name remained after installation: %v", tmpErr)
		}
		if err != nil {
			t.Fatalf("completed installation must still publish index update: %v", err)
		}
		if len(dbUpdateChan) != 1 {
			t.Fatalf("expected one index update, got %d", len(dbUpdateChan))
		}
		close(dbUpdateChan)
		if changed := f.dbUpdaterRoutine(dbUpdateChan); changed != 1 {
			t.Fatalf("expected one index commit, got %d", changed)
		}
		indexed, ok, dbErr := m.sdb.GetDeviceFile(f.ID, protocol.LocalDeviceID, name)
		must(t, dbErr)
		if !ok || indexed.IsDeleted() || indexed.Size != int64(len(data)) || !indexed.ModTime().Equal(file.ModTime()) {
			t.Fatalf("index not reconciled with installed file: %v, found=%v", indexed, ok)
		}
	}

	finish("target", "installed contents", true)
	if !strings.Contains(logCapture.String(), errRestoreModeForTest.Error()) {
		t.Fatal("permission restoration fault was not logged")
	}
	finish("next", "subsequent contents", false)
}
