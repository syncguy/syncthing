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
	"time"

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
	reads       int
}

func (d *failingIndexDB) Update(_ string, _ protocol.DeviceID, _ []protocol.FileInfo, _ ...db.UpdateOption) error {
	d.updates++
	return d.updateErr
}

func (d *failingIndexDB) GetDeviceSequence(_ string, _ protocol.DeviceID) (int64, error) {
	d.sequences++
	return 42, d.sequenceErr
}

func (d *failingIndexDB) GetDeviceFile(_ string, _ protocol.DeviceID, name string) (protocol.FileInfo, bool, error) {
	d.reads++
	return protocol.FileInfo{Name: name}, true, nil
}

type recordingIndexLogger struct {
	events.Logger
	notifications []map[string]any
}

func (l *recordingIndexLogger) Log(event events.EventType, data any) {
	if event == events.LocalIndexUpdated {
		l.notifications = append(l.notifications, data.(map[string]any))
	}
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

func TestCommittedIndexNotificationRecovery(t *testing.T) {
	injected := errors.New("sequence unavailable")
	database := &failingIndexDB{sequenceErr: injected}
	f := newIndexFailureFolder(database)
	logger := &recordingIndexLogger{Logger: events.NoopLogger}
	f.evLogger = logger

	committed, err := f.updateLocalsResult([]protocol.FileInfo{{Name: "installed"}})
	if !committed || !errors.Is(err, injected) || len(logger.notifications) != 0 {
		t.Fatalf("commit=%t err=%v notifications=%d", committed, err, len(logger.notifications))
	}

	// Do not issue another update while the committed notification is unresolved.
	committed, err = f.updateLocalsResult([]protocol.FileInfo{{Name: "later"}})
	if committed || !errors.Is(err, injected) || database.updates != 1 {
		t.Fatalf("unexpected second update: commit=%t err=%v updates=%d", committed, err, database.updates)
	}
	if len(logger.notifications) != 0 {
		t.Fatal("published a notification with no confirmed sequence")
	}

	database.sequenceErr = nil
	if err := f.retryIndexNotification(); err != nil {
		t.Fatal(err)
	}
	if database.updates != 1 || database.reads != 2 || len(logger.notifications) != 1 {
		t.Fatalf("updates=%d reads=%d notifications=%d", database.updates, database.reads, len(logger.notifications))
	}
	event := logger.notifications[0]
	names := event["filenames"].([]string)
	if event["sequence"] != int64(42) || len(names) != 1 || names[0] != "installed" {
		t.Fatalf("wrong recovered notification: %v", event)
	}
	if err := f.retryIndexNotification(); err != nil || len(logger.notifications) != 1 {
		t.Fatalf("duplicate notification or error: %v", err)
	}
}

func TestDBUpdaterCancelsBeforeScanNotification(t *testing.T) {
	injected := errors.New("injected final flush failure")
	f := newIndexFailureFolder(&failingIndexDB{updateErr: injected})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	jobs := make(chan dbUpdateJob, 1)
	scans := make(chan string)
	jobs <- dbUpdateJob{file: protocol.FileInfo{Name: "installed"}, jobType: dbUpdateHandleFile}
	close(jobs)
	done := make(chan error, 1)
	go func() {
		_, err := f.dbUpdaterRoutine(jobs, scans, cancel)
		done <- err
	}()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation blocked behind scan notification")
	}
	select {
	case <-scans:
	case <-time.After(5 * time.Second):
		t.Fatal("missing scan notification")
	}
	if err := <-done; !errors.Is(err, injected) {
		t.Fatal(err)
	}
}
