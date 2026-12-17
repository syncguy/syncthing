// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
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

// Inject a failure after reading the beginning of a real temporary image.
// Even an ErrNotExist from Read must not be confused with absence at Open.
type tempReadFaultFS struct {
	fs.Filesystem
	path  string
	fault error
	stop  context.CancelFunc
	reads int
}

func (f *tempReadFaultFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.path {
		return fd, err
	}
	return &tempReadFaultFile{File: fd, owner: f}, nil
}

type tempReadFaultFile struct {
	fs.File
	owner *tempReadFaultFS
}

func (f *tempReadFaultFile) Read(buf []byte) (int, error) {
	f.owner.reads++
	if f.owner.reads == 2 {
		if f.owner.stop != nil {
			f.owner.stop()
		}
		return 0, f.owner.fault
	}
	return f.File.Read(buf)
}

func TestTempLifecyclePreserveOnHashFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault error
		stop  bool
	}{
		{"read-error", io.ErrUnexpectedEOF, false},
		{"read-not-exist", fs.ErrNotExist, false},
		{"cancelled", context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			const w = protocol.MinBlockSize
			data := bytes.Repeat([]byte{7}, w+17)
			first := sha256.Sum256(data[:w])
			tail := sha256.Sum256(data[w:])
			file := protocol.FileInfo{
				Name: "image", Size: w + 17, RawBlockSize: w,
				Blocks: []protocol.BlockInfo{
					{Size: w, Hash: first[:]}, {Offset: w, Size: 17, Hash: tail[:]},
				},
			}
			temp := fs.TempName(file.Name)
			original := f.mtimefs
			writeFile(t, original, temp, data)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			faultFS := &tempReadFaultFS{Filesystem: original, path: temp, fault: tc.fault}
			if tc.stop {
				faultFS.stop = cancel
			}
			f.mtimefs = faultFS
			defer func() { f.mtimefs = original }()
			in := make(chan copyBlocksState, 1)
			if err := f.handleFile(ctx, file, in); !errors.Is(err, tc.fault) {
				t.Fatalf("hash failure: got %v, want %v", err, tc.fault)
			}
			if faultFS.reads != 2 || len(in) != 0 {
				t.Fatal("failed inspection published a pull state or did not read")
			}
			fd, err := original.Open(temp)
			must(t, err)
			got, err := io.ReadAll(fd)
			must(t, errors.Join(err, fd.Close()))
			if !bytes.Equal(got, data) {
				t.Fatal("temporary data changed after failed hash")
			}
			f.mtimefs = original
			must(t, f.handleFile(t.Context(), file, in))
			state := <-in
			defer state.stopFileContext()
			if state.reused != 2 || len(state.blocks) != 0 || !state.releaseProducer() {
				t.Fatal("retry did not reuse the entire preserved image")
			}
			if ok, err := state.finalClose(); !ok || err != nil {
				t.Fatalf("retry close=%t error=%v", ok, err)
			}
		})
	}
}

func TestTempLifecycleIdentityBeforeWriteAndInstall(t *testing.T) {
	for _, sparse := range []bool{false, true} {
		for _, partial := range []bool{false, true} {
			for _, phase := range []string{"before-write", "before-install", "unchanged"} {
				name := fmt.Sprintf("%s/sparse=%t/partial=%t", phase, sparse, partial)
				t.Run(name, func(t *testing.T) {
					_, f := setupSendReceiveFolder(t)
					f.DisableSparseFiles = !sparse
					const w = protocol.MinBlockSize
					data := bytes.Repeat([]byte{7}, w+17)
					h0 := sha256.Sum256(data[:w])
					h1 := sha256.Sum256(data[w:])
					file := protocol.FileInfo{
						Name: "image", Size: w + 17, RawBlockSize: w,
						Blocks: []protocol.BlockInfo{
							{Size: w, Hash: h0[:]}, {Offset: w, Size: 17, Hash: h1[:]},
						},
					}
					temp := fs.TempName(file.Name)
					initial := data
					if partial {
						initial = data[:w]
					}
					writeFile(t, f.mtimefs, temp, initial)
					in := make(chan copyBlocksState, 1)
					must(t, f.handleFile(t.Context(), file, in))
					state := <-in
					defer state.stopFileContext()
					replace := func() {
						info, err := f.mtimefs.Lstat(temp)
						must(t, err)
						must(t, f.mtimefs.Rename(temp, "saved"))
						writeFile(t, f.mtimefs, temp, bytes.Repeat([]byte{9}, int(info.Size())))
						must(t, f.mtimefs.Chtimes(temp, info.ModTime(), info.ModTime()))
					}
					if phase == "before-write" {
						replace()
						if writer, err := state.tempFile(); err == nil || writer != nil {
							t.Fatal("replacement opened for writing")
						}
						if !state.releaseProducer() {
							t.Fatal("missing finisher")
						}
						if ok, err := state.finalClose(); !ok || err == nil {
							t.Fatalf("close=%t error=%v", ok, err)
						}
						return
					}
					writer, err := state.tempFile()
					must(t, err)
					if partial {
						n, err := writer.WriteAt(data[w:], w)
						must(t, err)
						if n != 17 || !state.acceptCopy(file.Blocks[1], pullerNativeOther) {
							t.Fatal("tail not accepted")
						}
					}
					if !state.releaseProducer() {
						t.Fatal("missing finisher")
					}
					if ok, err := state.finalClose(); !ok || err != nil {
						t.Fatalf("close=%t error=%v", ok, err)
					}
					if phase == "before-install" {
						replace()
					}
					updates := make(chan dbUpdateJob, 1)
					err = f.performFinishWithReceipt(state.finishedFile(), protocol.FileInfo{}, false, temp, updates, nil, nil, nil, state.tempFinal)
					if phase == "before-install" {
						if err == nil || len(updates) != 0 {
							t.Fatal("replacement published to index")
						}
						if _, err := f.mtimefs.Lstat(file.Name); !fs.IsNotExist(err) {
							t.Fatal("unexpected installed file")
						}
						return
					}
					must(t, err)
					if len(updates) != 1 {
						t.Fatal("missing index job")
					}
					fd, err := f.mtimefs.Open(file.Name)
					must(t, err)
					got, err := io.ReadAll(fd)
					must(t, errors.Join(err, fd.Close()))
					if !bytes.Equal(got, data) {
						t.Fatal("installed bytes differ")
					}
				})
			}
		}
	}
}

type tempReplacementDuringWritableFS struct {
	fs.Filesystem
	temp        string
	replacement []byte
	replaced    bool
	removed     bool
}

func (f *tempReplacementDuringWritableFS) Stat(name string) (fs.FileInfo, error) {
	info, err := f.Filesystem.Stat(name)
	if err == nil && name == "." && !f.replaced {
		f.replaced = true
		before, statErr := f.Filesystem.Lstat(f.temp)
		if statErr != nil {
			return nil, statErr
		}
		if err := f.Filesystem.Rename(f.temp, "discarded-original"); err != nil {
			return nil, err
		}
		fd, err := f.Filesystem.Create(f.temp)
		if err != nil {
			return nil, err
		}
		if _, err := fd.Write(f.replacement); err != nil {
			fd.Close()
			return nil, err
		}
		if err := fd.Close(); err != nil {
			return nil, err
		}
		if err := f.Filesystem.Chtimes(f.temp, before.ModTime(), before.ModTime()); err != nil {
			return nil, err
		}
	}
	return info, err
}

// The test filesystem may not implement native capacity (notably on Windows).
// Supply a deterministic bounded capacity to reach the discard branch.
func (f *tempReplacementDuringWritableFS) Usage(string) (fs.Usage, error) {
	return fs.Usage{Total: 1 << 30, Free: 1 << 29}, nil
}

func (f *tempReplacementDuringWritableFS) Remove(name string) error {
	if name == f.temp {
		f.removed = true
	}
	return f.Filesystem.Remove(name)
}

// Replace the inspected temp while inWritableDir prepares its parent.
// Size and mtime stay equal: identity, rather than metadata, must reject it.
func TestTempLifecycleReplacementDuringDiscard(t *testing.T) {
	const w = protocol.MinBlockSize
	oldData := bytes.Repeat([]byte{3}, w)
	tempData := bytes.Repeat([]byte{7}, w)
	replacement := bytes.Repeat([]byte{9}, w)
	wantedSum := sha256.Sum256(bytes.Repeat([]byte{5}, w))
	file := protocol.FileInfo{
		Name: "image", Size: w, RawBlockSize: w,
		Blocks: []protocol.BlockInfo{{Size: w, Hash: wantedSum[:]}},
	}
	_, f := setupSendReceiveFolder(t, file)
	// The lease-backed path validates the exact indexed global generation
	// before inspecting the temporary object.
	global, ok, err := f.model.sdb.GetGlobalFile(f.folderID, file.Name)
	must(t, err)
	if !ok {
		t.Fatal("missing indexed global target")
	}
	file = global
	writeFile(t, f.mtimefs, file.Name, oldData)
	temp := fs.TempName(file.Name)
	writeFile(t, f.mtimefs, temp, tempData)
	initial, err := f.mtimefs.Lstat(temp)
	must(t, err)
	wrapped := &tempReplacementDuringWritableFS{
		Filesystem:  f.mtimefs,
		temp:        temp,
		replacement: replacement,
	}
	original := f.mtimefs
	f.mtimefs = wrapped
	defer func() { f.mtimefs = original }()
	p := newRollingPipeline()
	p.mu.Lock()
	lease := p.admitLocked(file.Size, 1)
	p.mu.Unlock()
	if lease == nil {
		t.Fatal("first image not admitted")
	}
	defer lease.close()
	in := make(chan copyBlocksState, 1)
	err = f.handleFileWithPipeline(t.Context(), file, in, false, lease)
	if err == nil || !wrapped.replaced || wrapped.removed || len(in) != 0 {
		t.Fatalf("discard did not preserve replacement: err=%v replaced=%t removed=%t published=%d", err, wrapped.replaced, wrapped.removed, len(in))
	}
	lease.close()
	p.mu.Lock()
	next := p.admitLocked(file.Size, 1)
	p.mu.Unlock()
	if next == nil {
		t.Fatal("failed discard retained the only active image slot")
	}
	next.close()
	replacedInfo, err := original.Lstat(temp)
	must(t, err)
	if original.SameFile(initial, replacedInfo) {
		t.Fatal("replacement did not change file identity")
	}
	if initial.IsRegular() != replacedInfo.IsRegular() || initial.Size() != replacedInfo.Size() || !initial.ModTime().Equal(replacedInfo.ModTime()) {
		t.Fatal("replacement did not retain metadata")
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{temp, replacement}, {file.Name, oldData},
	} {
		fd, err := original.Open(tc.name)
		must(t, err)
		got, readErr := io.ReadAll(fd)
		must(t, errors.Join(readErr, fd.Close()))
		if !bytes.Equal(got, tc.data) {
			t.Fatalf("%s changed", tc.name)
		}
	}
}

// Wrap a real descriptor and inject failures at the durability barrier.
// Close still closes the underlying descriptor exactly once.
type tempDurabilityFaultFS struct {
	fs.Filesystem
	syncErr, closeErr error
	syncs, closes     int
}

func (f *tempDurabilityFaultFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	return &tempDurabilityFaultFile{File: fd, owner: f}, nil
}

type tempDurabilityFaultFile struct {
	fs.File
	owner *tempDurabilityFaultFS
}

func (f *tempDurabilityFaultFile) Sync() error {
	f.owner.syncs++
	if f.owner.syncErr != nil {
		return f.owner.syncErr
	}
	return f.File.Sync()
}

func (f *tempDurabilityFaultFile) Close() error {
	f.owner.closes++
	return errors.Join(f.File.Close(), f.owner.closeErr)
}

func TestTempLifecycleDurabilityFailurePreventsInstall(t *testing.T) {
	injectedSync := errors.New("injected file sync error")
	injectedClose := errors.New("injected file close error")
	for _, tc := range []struct {
		name              string
		syncErr, closeErr error
		fsync             bool
	}{
		{"sync", injectedSync, nil, true},
		{"close", nil, injectedClose, true},
		{"both", injectedSync, injectedClose, true},
		{"close-without-sync", injectedSync, injectedClose, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			realFS := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			faultFS := &tempDurabilityFaultFS{Filesystem: realFS, syncErr: tc.syncErr, closeErr: tc.closeErr}
			oldData, newData := []byte("old image"), []byte("new image")
			hash := sha256.Sum256(newData)
			file := protocol.FileInfo{
				Name: "image", Size: int64(len(newData)), RawBlockSize: protocol.MinBlockSize,
				Blocks: []protocol.BlockInfo{{Size: len(newData), Hash: hash[:]}},
			}
			writeFile(t, realFS, file.Name, oldData)
			original := f.mtimefs
			f.mtimefs = faultFS
			defer func() { f.mtimefs = original }()
			s := newSharedPullerState(file, faultFS, f.ID, fs.TempName(file.Name), file.Blocks, nil, true, true, protocol.FileInfo{Name: file.Name}, false, tc.fsync)
			s.checkTempObject = true
			s.startProducer()
			writer, err := s.tempFile()
			must(t, err)
			must(t, writeExactAt(writer, newData, 0))
			if !s.acceptCopy(file.Blocks[0], pullerNativeOther) || !s.releaseProducer() {
				t.Fatal("block acceptance or finisher election failed")
			}
			in := make(chan *sharedPullerState, 1)
			in <- s
			close(in)
			updates := make(chan dbUpdateJob, 1)
			scans := make(chan string, 1)
			f.finisherRoutine(t.Context(), in, updates, scans)
			if len(updates) != 0 || s.failed() == nil || !s.closed {
				t.Fatal("durability failure reached installation or index")
			}
			if errors.Is(s.failed(), injectedSync) != (tc.fsync && tc.syncErr != nil) ||
				errors.Is(s.failed(), injectedClose) != (tc.closeErr != nil) {
				t.Fatalf("unexpected close error: %v", s.failed())
			}
			wantSyncs := 0
			if tc.fsync {
				wantSyncs = 1
			}
			if faultFS.syncs != wantSyncs || faultFS.closes != 1 {
				t.Fatalf("syncs=%d closes=%d", faultFS.syncs, faultFS.closes)
			}
			for path, want := range map[string][]byte{file.Name: oldData, s.tempName: newData} {
				fd, err := realFS.Open(path)
				must(t, err)
				got, err := io.ReadAll(fd)
				must(t, errors.Join(err, fd.Close()))
				if !bytes.Equal(got, want) {
					t.Fatalf("data changed: %s", path)
				}
			}
		})
	}
}
