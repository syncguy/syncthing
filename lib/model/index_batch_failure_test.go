// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
)

type failingIndexDB struct {
	db.DB
	updateErr   error
	sequenceErr error
	updates     int
	sequences   int
}

func (d *failingIndexDB) Update(_ string, _ protocol.DeviceID, _ []protocol.FileInfo, _ ...db.UpdateOption) error {
	d.updates++
	return d.updateErr
}

func (d *failingIndexDB) GetDeviceSequence(_ string, _ protocol.DeviceID) (int64, error) {
	d.sequences++
	return 42, d.sequenceErr
}

func newIndexFailureFolder(database db.DB) *sendReceiveFolder {
	return &sendReceiveFolder{folder: &folder{
		stateTracker:        newStateTracker("test", events.NoopLogger),
		FolderConfiguration: config.FolderConfiguration{ID: "test", DisableFsync: true},
		db:                  database,
		sl:                  slog.Default(),
	}}
}

func TestDBUpdaterFailureDrains(t *testing.T) {
	injected := errors.New("injected index failure")
	for _, tc := range []struct {
		name        string
		updateErr   error
		sequenceErr error
		committed   int
		sequences   int
	}{
		{name: "update", updateErr: injected},
		{name: "notification", sequenceErr: injected, committed: MaxBatchSizeFiles, sequences: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := &failingIndexDB{updateErr: tc.updateErr, sequenceErr: tc.sequenceErr}
			f := newIndexFailureFolder(database)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			const count = MaxBatchSizeFiles + 1
			jobs := make(chan dbUpdateJob, count)
			scans := make(chan string, count)
			for i := range count {
				jobs <- dbUpdateJob{file: protocol.FileInfo{Name: fmt.Sprint(i)}, jobType: dbUpdateHandleFile}
			}
			close(jobs)

			changed, err := f.dbUpdaterRoutine(jobs, scans, cancel)
			if !errors.Is(err, injected) || changed != tc.committed {
				t.Fatalf("changed=%d err=%v, want %d and injected error", changed, err, tc.committed)
			}
			if ctx.Err() != context.Canceled {
				t.Fatal("iteration not cancelled")
			}
			if database.updates != 1 || database.sequences != tc.sequences {
				t.Fatalf("unexpected calls: updates=%d sequences=%d", database.updates, database.sequences)
			}
			if len(jobs) != 0 || len(scans) != count {
				t.Fatalf("jobs remaining=%d scans=%d, want 0 and %d", len(jobs), len(scans), count)
			}
		})
	}
}

func TestDBUpdaterFinalFlushFailure(t *testing.T) {
	injected := errors.New("injected final flush failure")
	database := &failingIndexDB{updateErr: injected}
	f := newIndexFailureFolder(database)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jobs := make(chan dbUpdateJob, 1)
	scans := make(chan string, 1)
	jobs <- dbUpdateJob{file: protocol.FileInfo{Name: "installed"}, jobType: dbUpdateHandleFile}
	close(jobs)
	changed, err := f.dbUpdaterRoutine(jobs, scans, cancel)
	if changed != 0 || !errors.Is(err, injected) || ctx.Err() != context.Canceled {
		t.Fatalf("changed=%d err=%v context=%v", changed, err, ctx.Err())
	}
	if len(scans) != 1 || <-scans != "installed" {
		t.Fatal("installed file not scheduled for reconciliation")
	}
}
