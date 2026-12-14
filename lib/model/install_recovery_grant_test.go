// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/semaphore"
)

type recoveryGrantDB struct {
	db.DB
	hook func() error
}

func (d *recoveryGrantDB) GetDeviceFile(folder string, device protocol.DeviceID, name string) (protocol.FileInfo, bool, error) {
	if d.hook != nil {
		hook := d.hook
		d.hook = nil
		if err := hook(); err != nil {
			return protocol.FileInfo{}, false, err
		}
	}
	return d.DB.GetDeviceFile(folder, device, name)
}

// Exercise the production recovery permit, not only Semaphore in isolation.
// A second owner B must not lose its permit when recovery A releases its
// original grant following a capacity change.
func TestInstallRecoveryExactGrant(t *testing.T) {
	for _, mode := range []string{"zero-to-one", "two-zero-one", "error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			m, f := setupSendReceiveFolder(t)
			t.Cleanup(m.evCancel)
			capacity := 2
			if mode == "zero-to-one" {
				capacity = 0
			}
			f.ioLimiter = semaphore.New(capacity)
			var releaseB func()
			defer func() {
				if releaseB != nil {
					releaseB()
				}
			}()
			if capacity == 2 {
				var err error
				releaseB, err = f.ioLimiter.AcquireWithContext(t.Context(), 1)
				must(t, err)
			}
			// Already committed generation: the recovery still acquires a
			// permit and reads the index before removing the durable intent.
			target := protocol.FileInfo{Name: "image", Type: protocol.FileInfoTypeFile, Version: protocol.Vector{}.Update(myID.Short())}
			must(t, f.db.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{target}))
			target, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, target.Name)
			must(t, err)
			if !ok {
				t.Fatal("missing indexed target")
			}
			_, err = f.recordInstallIntent(target, protocol.FileInfo{}, false, fs.TempName(target.Name))
			must(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			injected := errors.New("recovery read failure")
			database := &recoveryGrantDB{DB: f.db}
			f.db = database
			defer func() { f.db = database.DB }()
			database.hook = func() error {
				if capacity == 0 {
					f.ioLimiter.SetCapacity(1)
					var err error
					releaseB, err = f.ioLimiter.AcquireWithContext(ctx, 1)
					must(t, err)
				} else {
					f.ioLimiter.SetCapacity(0)
					f.ioLimiter.SetCapacity(1)
				}
				switch mode {
				case "error":
					return injected
				case "cancel":
					cancel()
					return ctx.Err()
				default:
					return nil
				}
			}
			err = f.recoverInstallIntents(ctx)
			switch mode {
			case "error":
				if !errors.Is(err, injected) {
					t.Fatalf("expected injected failure, got %v", err)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
			default:
				must(t, err)
			}
			if got := f.ioLimiter.Available(); got != 0 {
				t.Fatalf("recovery released another owner's permit: available=%d", got)
			}
			pending, err := f.hasInstallIntents()
			must(t, err)
			if pending != (mode == "error" || mode == "cancel") {
				t.Fatal("unexpected durable intent state")
			}
			releaseB()
			releaseB = nil
			if got := f.ioLimiter.Available(); got != 1 {
				t.Fatalf("capacity after B release=%d", got)
			}
			must(t, f.recoverInstallIntents(t.Context()))
			if got := f.ioLimiter.Available(); got != 1 {
				t.Fatalf("retry leaked permit: %d", got)
			}
			pending, err = f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("retry retained committed intent")
			}
		})
	}
}
