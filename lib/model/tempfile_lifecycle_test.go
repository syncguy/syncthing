// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type lifecycleBarrierFS struct {
	fs.Filesystem
	openEntered, openProceed   chan struct{}
	closeEntered, closeProceed chan struct{}
	opens, closes              atomic.Int32
}

func (f *lifecycleBarrierFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if f.opens.Add(1) == 1 {
		close(f.openEntered)
	}
	<-f.openProceed
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	return &lifecycleBarrierFile{File: fd, owner: f}, nil
}

type lifecycleBarrierFile struct {
	fs.File
	owner *lifecycleBarrierFS
}

func (f *lifecycleBarrierFile) Close() error {
	if f.owner.closes.Add(1) == 1 {
		close(f.owner.closeEntered)
	}
	<-f.owner.closeProceed
	return f.File.Close()
}

func waitLifecycleSignal(t *testing.T, ch <-chan struct{}, phase string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("Timed out: %s", phase)
	}
}

func TestTempLifecycleFailureDuringOpen(t *testing.T) {
	ffs := &lifecycleBarrierFS{
		Filesystem:   fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
		openEntered:  make(chan struct{}),
		openProceed:  make(chan struct{}),
		closeEntered: make(chan struct{}),
		closeProceed: make(chan struct{}),
	}
	allowOpen := sync.OnceFunc(func() { close(ffs.openProceed) })
	allowClose := sync.OnceFunc(func() { close(ffs.closeProceed) })
	defer allowOpen()
	defer allowClose()

	s := &sharedPullerState{
		fs: ffs, tempName: "temp", ignorePerms: true,
	}
	s.startProducer()
	result := make(chan error, 1)
	go func() {
		w, err := s.tempFile()
		if w != nil {
			err = errors.New("writer returned despite file failure")
		}
		result <- err
	}()
	waitLifecycleSignal(t, ffs.openEntered, "OpenFile entered")

	injected := errors.New("failure during open")
	failed := make(chan struct{})
	go func() {
		s.fail(injected)
		close(failed)
	}()
	waitLifecycleSignal(t, failed, "failure recorded during blocked OpenFile")
	allowOpen()
	select {
	case err := <-result:
		if !errors.Is(err, injected) {
			t.Fatalf("Unexpected open result: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Open did not return")
	}
	if !s.releaseProducer() {
		t.Fatal("Last producer did not elect finisher")
	}

	closed := make(chan error, 1)
	go func() {
		ok, err := s.finalClose()
		if !ok {
			err = errors.New("finisher refused to close")
		}
		closed <- err
	}()
	waitLifecycleSignal(t, ffs.closeEntered, "Close entered")
	snapshot := make(chan struct{})
	go func() {
		s.Progress()
		close(snapshot)
	}()
	waitLifecycleSignal(t, snapshot, "progress during blocked Close")
	duplicate := make(chan bool, 1)
	go func() {
		ok, _ := s.finalClose()
		duplicate <- ok
	}()
	select {
	case ok := <-duplicate:
		if ok {
			t.Fatal("Duplicate finisher accepted")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Duplicate finisher blocked on Close")
	}
	allowClose()
	select {
	case err := <-closed:
		if !errors.Is(err, injected) {
			t.Fatalf("First failure not preserved: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	if ffs.opens.Load() != 1 || ffs.closes.Load() != 1 {
		t.Fatalf("opens=%d closes=%d", ffs.opens.Load(), ffs.closes.Load())
	}
	if s.writer != nil || !s.closed || s.closing {
		t.Fatal("Writer or closing state leaked")
	}
}

func TestTempLifecycleConcurrentOpen(t *testing.T) {
	ffs := &lifecycleBarrierFS{
		Filesystem:   fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
		openEntered:  make(chan struct{}),
		openProceed:  make(chan struct{}),
		closeEntered: make(chan struct{}),
		closeProceed: make(chan struct{}),
	}
	allowOpen := sync.OnceFunc(func() { close(ffs.openProceed) })
	defer allowOpen()
	close(ffs.closeProceed)
	s := &sharedPullerState{
		fs: ffs, tempName: "temp", ignorePerms: true,
		file:       protocol.FileInfo{Blocks: []protocol.BlockInfo{{}}},
		copyNeeded: 1, copyTotal: 1,
	}
	s.startProducer()
	ticket, err := s.reserveTicket(t.Context(), s.file.Blocks[0])
	if err != nil {
		t.Fatal(err)
	}
	type opened struct {
		w   *lockedWriterAt
		err error
	}
	results := make(chan opened, 2)
	open := func() {
		w, err := s.tempFile()
		results <- opened{w, err}
	}
	go open()
	waitLifecycleSignal(t, ffs.openEntered, "first OpenFile")
	go open()
	allowOpen()
	var writer *lockedWriterAt
	for range 2 {
		select {
		case result := <-results:
			if result.err != nil || result.w == nil {
				t.Fatalf("open: %v", result.err)
			}
			if writer != nil && result.w != writer {
				t.Fatal("Concurrent callers received different writers")
			}
			writer = result.w
		case <-time.After(5 * time.Second):
			t.Fatal("Open did not return")
		}
	}
	if !s.beginTicket(ticket) {
		t.Fatal("ticket not admitted")
	}
	if s.releaseProducer() || !s.completeTicket(t.Context(), ticket, s.zeroPullResult(ticket.block)) {
		t.Fatal("Unexpected finisher election")
	}
	if ok, err := s.finalClose(); !ok || err != nil {
		t.Fatalf("close=%v err=%v", ok, err)
	}
	if ffs.opens.Load() != 1 || ffs.closes.Load() != 1 {
		t.Fatalf("opens=%d closes=%d", ffs.opens.Load(), ffs.closes.Load())
	}
	if w, err := s.tempFile(); w != nil || err == nil {
		t.Fatal("Closed file reopened")
	}
}

type syncCloseFaultFile struct {
	fs.File
	syncErr, closeErr error
	syncs, closes     int
}

func (f *syncCloseFaultFile) Sync() error {
	f.syncs++
	return f.syncErr
}

func (f *syncCloseFaultFile) Close() error {
	f.closes++
	return f.closeErr
}

func TestTempSyncCloseErrors(t *testing.T) {
	syncErr := errors.New("injected sync failure")
	closeErr := errors.New("injected close failure")
	for _, tc := range []struct {
		name              string
		fsync             bool
		syncErr, closeErr error
	}{
		{"success", true, nil, nil},
		{"sync failure", true, syncErr, nil},
		{"close failure", true, nil, closeErr},
		{"both failures", true, syncErr, closeErr},
		{"sync disabled", false, syncErr, nil},
		{"close failure without sync", false, syncErr, closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fd := &syncCloseFaultFile{syncErr: tc.syncErr, closeErr: tc.closeErr}
			w := &lockedWriterAt{fd: fd}
			err := w.SyncClose(tc.fsync)
			wantSync := tc.fsync && tc.syncErr != nil
			wantClose := tc.closeErr != nil
			if errors.Is(err, syncErr) != wantSync || errors.Is(err, closeErr) != wantClose ||
				(err != nil) != (wantSync || wantClose) {
				t.Fatalf("unexpected error: %v", err)
			}
			wantSyncs := 0
			if tc.fsync {
				wantSyncs = 1
			}
			if fd.syncs != wantSyncs || fd.closes != 1 {
				t.Fatalf("syncs=%d closes=%d", fd.syncs, fd.closes)
			}
		})
	}
}
