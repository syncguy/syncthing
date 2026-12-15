// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type receiptMetadataFaultFS struct {
	fs.Filesystem
	mode  string
	fault error
	calls int
}

func (f *receiptMetadataFaultFS) SetXattr(name string, attrs []protocol.Xattr, filter fs.XattrFilter) error {
	if f.mode == "xattr" {
		f.calls++
		return f.fault
	}
	return f.Filesystem.SetXattr(name, attrs, filter)
}

func (f *receiptMetadataFaultFS) Chtimes(name string, atime, mtime time.Time) error {
	if f.mode == "mtime" || f.mode == "missing-mapping" {
		f.calls++
		if f.mode == "missing-mapping" {
			return nil
		}
		return f.fault
	}
	return f.Filesystem.Chtimes(name, atime, mtime)
}

func TestIndexReceiptMetadataFailure(t *testing.T) {
	for _, mode := range []string{"xattr", "mtime", "missing-mapping", "success"} {
		t.Run(mode, func(t *testing.T) {
			m, f := setupSendReceiveFolder(t)
			t.Cleanup(m.evCancel)
			f.IgnorePerms = true
			cur := createEmptyFileInfo(t, "metadata", f.mtimefs)
			target := cur
			target.ModifiedS += 3600
			target.Version = cur.Version.Copy().Update(device1.Short())
			f.SyncXattrs = mode == "xattr"
			injected := errors.New("injected metadata error")
			fault := &receiptMetadataFaultFS{Filesystem: f.mtimefs, mode: mode, fault: injected}
			f.mtimefs = fault
			sub := m.evLogger.Subscribe(events.ItemStarted | events.ItemFinished | events.ItemIndexResult)
			defer sub.Unsubscribe()
			jobs := make(chan dbUpdateJob, 1)
			scans := make(chan string, 4)
			f.shortcutFile(target, cur, jobs, scans)
			start, err := sub.Poll(time.Second)
			must(t, err)
			finish, err := sub.Poll(time.Second)
			must(t, err)
			if start.Type != events.ItemStarted || finish.Type != events.ItemFinished {
				t.Fatalf("wrong event order: %v %v", start.Type, finish.Type)
			}
			startData, data := start.Data.(map[string]any), finish.Data.(map[string]any)
			if startData["attemptID"] != data["attemptID"] || startData["attemptEpoch"] != data["attemptEpoch"] {
				t.Fatalf("uncorrelated metadata events: %v %v", startData, data)
			}
			if mode == "success" {
				if len(jobs) != 1 || data["indexStatus"] != "pending" {
					t.Fatalf("successful metadata not pending: jobs=%d event=%v", len(jobs), data)
				}
				job := <-jobs
				if job.receipt == nil || !job.receipt.metadata || job.receipt.attemptID != data["attemptID"] {
					t.Fatalf("missing metadata receipt: %+v", job)
				}
				return
			}
			message, _ := data["error"].(*string)
			expected := injected.Error()
			if mode == "missing-mapping" {
				expected = "installed timestamp not confirmed"
			}
			if fault.calls != 1 || len(jobs) != 0 || data["indexStatus"] != "not_installed" || message == nil || !strings.Contains(*message, expected) {
				t.Fatalf("false metadata success: calls=%d jobs=%d event=%v", fault.calls, len(jobs), data)
			}
			if _, err := sub.Poll(20 * time.Millisecond); !errors.Is(err, events.ErrTimeout) {
				t.Fatalf("unexpected terminal index receipt: %v", err)
			}
		})
	}
}
