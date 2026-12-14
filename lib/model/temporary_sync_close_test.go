// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
)

type temporarySyncCloseFault struct {
	fs.File
	syncErr, closeErr error
	syncs, closes     int
}

func (f *temporarySyncCloseFault) Sync() error {
	f.syncs++
	return errors.Join(f.File.Sync(), f.syncErr)
}

func (f *temporarySyncCloseFault) Close() error {
	f.closes++
	return errors.Join(f.File.Close(), f.closeErr)
}

func TestTemporarySyncCloseErrors(t *testing.T) {
	for _, mode := range []string{"sync", "close", "both", "disabled-sync"} {
		t.Run(mode, func(t *testing.T) {
			ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			fd, err := ffs.Create("temporary")
			must(t, err)
			syncErr, closeErr := errors.New("injected Sync"), errors.New("injected Close")
			fault := &temporarySyncCloseFault{File: fd}
			if mode != "close" {
				fault.syncErr = syncErr
			}
			if mode == "close" || mode == "both" || mode == "disabled-sync" {
				fault.closeErr = closeErr
			}
			writer := &lockedWriterAt{fd: fault}
			fsync := mode != "disabled-sync"
			err = writer.SyncClose(fsync)
			wantSync := fsync && fault.syncErr != nil
			wantClose := fault.closeErr != nil
			if errors.Is(err, syncErr) != wantSync || errors.Is(err, closeErr) != wantClose ||
				fault.closes != 1 || (fault.syncs == 1) != fsync {
				t.Fatalf("wrong durability barrier: sync=%d close=%d err=%v", fault.syncs, fault.closes, err)
			}
		})
	}
}
