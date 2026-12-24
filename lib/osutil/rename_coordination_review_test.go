// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package osutil_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

type destinationAfterCloseFS struct {
	fs.Filesystem
	action string
	fail   bool
}

func (f *destinationAfterCloseFS) wrap(name string, fd fs.File, err error) (fs.File, error) {
	if err != nil {
		return nil, err
	}
	return &destinationAfterCloseFile{File: fd, action: func(info fs.FileInfo) error {
		switch f.action {
		case "vanish":
			return f.Filesystem.Remove(name)
		case "shorten":
			fd, err := f.Filesystem.OpenFile(name, fs.OptReadWrite, 0)
			if err != nil {
				return err
			}
			return errors.Join(fd.Truncate(1), fd.Close())
		case "replace":
			if err := f.Filesystem.Rename(name, "held-copy"); err != nil {
				return err
			}
			if err := fs.WriteFile(f.Filesystem, name, []byte("replacement"), 0o600); err != nil {
				return err
			}
			return f.Filesystem.Chtimes(name, info.ModTime(), info.ModTime())
		default:
			panic("unexpected test action")
		}
	}, fail: f.fail}, nil
}

func (f *destinationAfterCloseFS) Create(name string) (fs.File, error) {
	fd, err := f.Filesystem.Create(name)
	return f.wrap(name, fd, err)
}

func (f *destinationAfterCloseFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) == 0 {
		return fd, err
	}
	return f.wrap(name, fd, err)
}

type destinationAfterCloseFile struct {
	fs.File
	action func(fs.FileInfo) error
	fail   bool
}

func (f *destinationAfterCloseFile) Close() error {
	info, err := f.File.Stat()
	if err != nil {
		_ = f.File.Close()
		return err
	}
	if err := f.File.Close(); err != nil {
		return err
	}
	if err := f.action(info); err != nil {
		return err
	}
	if f.fail {
		return errCoordinationInjected
	}
	return nil
}

func TestRenameCoordinationSuccessfulCloseDestinationChange(t *testing.T) {
	for _, action := range []string{"replace", "vanish", "shorten"} {
		t.Run(action, func(t *testing.T) {
			src, dst := coordinationFS(), basicCoordinationFS(t)
			putCoordinationFile(t, src, "source", "old content")
			err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, &destinationAfterCloseFS{Filesystem: dst, action: action}, "source", "archive")
			_, sourceErr := src.Lstat("source")
			t.Logf("successful destination Close followed by %s: operation err=%v, source stat err=%v", action, err, sourceErr)
			if err == nil {
				t.Error("must not report success when the copied destination was replaced or vanished")
			}
			checkCoordinationFile(t, src, "source", "old content")
			if action == "replace" {
				checkCoordinationFile(t, dst, "archive", "replacement")
				checkCoordinationFile(t, dst, "held-copy", "old content")
			} else if action == "vanish" {
				checkCoordinationMissing(t, dst, "archive")
			} else {
				checkCoordinationFile(t, dst, "archive", "o")
			}
		})
	}
}

type publicCopyFaultFS struct{ fs.Filesystem }

func (f *publicCopyFaultFS) Create(name string) (fs.File, error) {
	fd, err := f.Filesystem.Create(name)
	if err != nil {
		return nil, err
	}
	return &faultCoordinationFile{File: fd, fault: "write"}, nil
}

func (f *publicCopyFaultFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil || flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) == 0 {
		return fd, err
	}
	return &faultCoordinationFile{File: fd, fault: "write"}, nil
}

func TestRenameCoordinationPublicCopyFailure(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "old content")
	putCoordinationFile(t, dst, "unrelated", "keep")
	err := osutil.Copy(fs.CopyRangeMethodStandard, src, &publicCopyFaultFS{dst}, "source", "archive")
	if !errors.Is(err, errCoordinationInjected) {
		t.Fatalf("write failure not propagated: %v", err)
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "unrelated", "keep")
	if info, err := dst.Lstat("archive"); err == nil {
		t.Logf("public Copy left a newly created partial destination, size=%d", info.Size())
	}
	checkCoordinationMissing(t, dst, "archive")
	if err := osutil.Copy(fs.CopyRangeMethodStandard, src, dst, "source", "archive"); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, dst, "archive", "old content")
	checkCoordinationFile(t, src, "source", "old content")
}

func TestRenameCoordinationPublicCopyOverwrite(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "new")
	putCoordinationFile(t, dst, "archive", "longer previous content")
	if err := osutil.Copy(fs.CopyRangeMethodStandard, src, dst, "source", "archive"); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, src, "source", "new")
	checkCoordinationFile(t, dst, "archive", "new")
}

func TestRenameCoordinationPublicCopyReplacement(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "old content")
	err := osutil.Copy(fs.CopyRangeMethodStandard, src, &destinationAfterCloseFS{Filesystem: dst, action: "replace", fail: true}, "source", "archive")
	if !errors.Is(err, errCoordinationInjected) {
		t.Fatalf("close error not propagated: %v", err)
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "archive", "replacement")
	checkCoordinationFile(t, dst, "held-copy", "old content")
}

type heldMutationFS struct {
	fs.Filesystem
	mode    string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldMutationFS) hold() {
	f.once.Do(func() { close(f.entered) })
	<-f.release
}

func (f *heldMutationFS) Rename(from, to string) error {
	if f.mode == "rename" && from == "source" {
		f.hold()
	}
	return f.Filesystem.Rename(from, to)
}

func (f *heldMutationFS) Remove(name string) error {
	if f.mode == "remove" && name == "source" {
		f.hold()
	}
	return f.Filesystem.Remove(name)
}

type heldProbeFS struct {
	fs.Filesystem
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldProbeFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil || name != "source" || flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) != 0 {
		return fd, err
	}
	hold := false
	f.once.Do(func() { hold = true })
	if !hold {
		return fd, nil
	}
	return &heldProbeFile{File: fd, entered: f.entered, release: f.release}, nil
}

type heldProbeFile struct {
	fs.File
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldProbeFile) Stat() (fs.FileInfo, error) {
	f.once.Do(func() {
		close(f.entered)
		<-f.release
	})
	return f.File.Stat()
}

func TestRenameCoordinationWindowsProbeDoesNotBlockMutation(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows handle sharing regression")
	}
	for _, mode := range []string{"rename", "remove"} {
		t.Run(mode, func(t *testing.T) {
			src := basicCoordinationFS(t)
			putCoordinationFile(t, src, "source", "old image")
			a := &heldMutationFS{Filesystem: src, mode: mode, entered: make(chan struct{}), release: make(chan struct{})}
			b := &heldProbeFS{Filesystem: src, entered: make(chan struct{}), release: make(chan struct{})}
			var aOnce, bOnce sync.Once
			releaseA := func() { aOnce.Do(func() { close(a.release) }) }
			releaseB := func() { bOnce.Do(func() { close(b.release) }) }
			t.Cleanup(releaseA)
			t.Cleanup(releaseB)
			var dst fs.Filesystem = a
			if mode == "remove" {
				dst = coordinationFS()
			}
			aDone := make(chan error, 1)
			go func() {
				aDone <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, a, dst, "source", "archive")
			}()
			select {
			case <-a.entered:
			case err := <-aDone:
				t.Fatalf("A failed before mutation barrier: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("A did not reach mutation barrier")
			}
			bDst := coordinationFS()
			bDone := startCoordinationB(b, bDst)
			select {
			case <-b.entered:
			case err := <-bDone:
				t.Fatalf("B completed before its identity handle barrier: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("B did not reach Stat with an open handle")
			}
			releaseA()
			aErr := waitCoordinationResult(t, aDone)
			t.Logf("A %s while B identity handle remains open: err=%v", mode, aErr)
			releaseB()
			bErr := waitCoordinationResult(t, bDone)
			if aErr != nil {
				t.Fatalf("B identity probe interfered with A %s: %v", mode, aErr)
			}
			if bErr == nil {
				t.Fatal("B should not move the consumed source")
			}
			checkCoordinationFile(t, dst, "archive", "old image")
			checkCoordinationMissing(t, src, "source")
			checkCoordinationMissing(t, bDst, "archive")
		})
	}
}

type slowProbeFS struct {
	fs.Filesystem
	probes chan chan struct{}
	stop   chan struct{}
}

func (f *slowProbeFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil || name != "source" || flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) != 0 {
		return fd, err
	}
	return &slowProbeFile{File: fd, probes: f.probes, stop: f.stop}, nil
}

type slowProbeFile struct {
	fs.File
	probes chan chan struct{}
	stop   chan struct{}
}

func (f *slowProbeFile) Stat() (fs.FileInfo, error) {
	release := make(chan struct{})
	select {
	case f.probes <- release:
		select {
		case <-release:
		case <-f.stop:
		}
	case <-f.stop:
	}
	return f.File.Stat()
}

func TestRenameCoordinationSlowBasicProgress(t *testing.T) {
	src, dst := basicCoordinationFS(t), coordinationFS()
	putCoordinationFile(t, src, "source", "slow metadata")
	slow := &slowProbeFS{Filesystem: src, probes: make(chan chan struct{}), stop: make(chan struct{})}
	var once sync.Once
	stop := func() { once.Do(func() { close(slow.stop) }) }
	t.Cleanup(stop)
	done := make(chan error, 1)
	go func() {
		done <- osutil.Copy(fs.CopyRangeMethodStandard, slow, dst, "source", "archive")
	}()
	for probe := 1; ; probe++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("slow basic FS completed after %d metadata probes while unrelated operations continued", probe-1)
			checkCoordinationFile(t, dst, "archive", "slow metadata")
			checkCoordinationFile(t, src, "source", "slow metadata")
			return
		case release := <-slow.probes:
			for range 5 {
				a, b := coordinationFS(), coordinationFS()
				putCoordinationFile(t, a, "source", "short operation")
				if err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, a, b, "source", "archive"); err != nil {
					t.Fatal(err)
				}
			}
			close(release)
			if probe >= 4 {
				stop()
				if err := waitCoordinationResult(t, done); err != nil {
					t.Fatal(err)
				}
				t.Fatalf("four metadata probes were invalidated by unrelated short operations; no progress until those operations stopped")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("slow metadata operation neither progressed nor reached next barrier")
		}
	}
}

type swapSecondProbeFS struct {
	fs.Filesystem
	linkTo  string
	probes  int
	swapped chan struct{}
}

func (f *swapSecondProbeFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if name == "source" && flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) == 0 {
		f.probes++
		if f.probes == 2 {
			if err := f.Filesystem.Rename(name, "old-source"); err != nil {
				return nil, err
			}
			if err := os.Link(f.linkTo, filepath.Join(f.URI(), name)); err != nil {
				return nil, err
			}
			close(f.swapped)
		}
	}
	return f.Filesystem.OpenFile(name, flags, mode)
}

func TestRenameCoordinationSnapshotChangeConflict(t *testing.T) {
	aSrc, bSrc, aDst, bDst := basicCoordinationFS(t), basicCoordinationFS(t), coordinationFS(), coordinationFS()
	putCoordinationFile(t, aSrc, "source", "old file")
	putCoordinationFile(t, bSrc, "source", "new file")
	linkTo := filepath.Join(bSrc.URI(), "source")
	probe := filepath.Join(aSrc.URI(), "link-probe")
	if err := os.Link(linkTo, probe); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if err := os.Remove(probe); err != nil {
		t.Fatal(err)
	}
	release, bDone := startCoordinationHold(t, bSrc, bDst, false)
	swapped := &swapSecondProbeFS{Filesystem: aSrc, linkTo: linkTo, swapped: make(chan struct{})}
	aDone := startCoordinationB(swapped, aDst)
	select {
	case <-swapped.swapped:
	case err := <-aDone:
		t.Fatalf("A completed without revalidating its resource snapshot: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("A did not revalidate its snapshot")
	}
	waitCoordinationBlocked(t, aDone)
	release()
	if err := waitCoordinationResult(t, bDone); err != nil {
		t.Fatal(err)
	}
	if err := waitCoordinationResult(t, aDone); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, aSrc, "old-source", "old file")
	checkCoordinationFile(t, aDst, "archive", "new file")
	checkCoordinationFile(t, bDst, "archive", "new file")
	checkCoordinationMissing(t, aSrc, "source")
	checkCoordinationMissing(t, bSrc, "source")
}

func TestRenameCoordinationPublicCopySuccessfulCloseReplacement(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "old content")
	err := osutil.Copy(fs.CopyRangeMethodStandard, src, &destinationAfterCloseFS{Filesystem: dst, action: "replace"}, "source", "archive")
	if err == nil {
		t.Fatal("public Copy reported success for a replaced destination")
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "archive", "replacement")
	checkCoordinationFile(t, dst, "held-copy", "old content")
}

func TestRenameCoordinationPublicCopyExistingFailure(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "new data")
	putCoordinationFile(t, dst, "archive", "existing data")
	err := osutil.Copy(fs.CopyRangeMethodStandard, src, &publicCopyFaultFS{dst}, "source", "archive")
	if !errors.Is(err, errCoordinationInjected) {
		t.Fatalf("write failure not propagated: %v", err)
	}
	checkCoordinationFile(t, src, "source", "new data")
	// Windows has always removed an existing destination during
	// preparation. On Unix, where the existing inode is overwritten,
	// don't additionally unlink that pre-existing file on failure.
	if runtime.GOOS == "windows" {
		checkCoordinationMissing(t, dst, "archive")
	} else {
		checkCoordinationFile(t, dst, "archive", "n")
	}
}

type swapBeforeCopyOpenFS struct {
	fs.Filesystem
	once sync.Once
}

func (f *swapBeforeCopyOpenFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if name == "archive" && flags&(fs.OptCreate|fs.OptReadWrite|fs.OptWriteOnly) != 0 {
		var swapErr error
		f.once.Do(func() {
			if _, err := f.Filesystem.Lstat(name); err == nil {
				swapErr = f.Filesystem.Rename(name, "held-existing")
			} else if !fs.IsNotExist(err) {
				swapErr = err
			}
			if swapErr == nil {
				swapErr = fs.WriteFile(f.Filesystem, name, []byte("replacement"), 0o600)
			}
		})
		if swapErr != nil {
			return nil, swapErr
		}
	}
	return f.Filesystem.OpenFile(name, flags, mode)
}

func TestRenameCoordinationPublicCopyBeforeOpenReplacement(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "new data")
	putCoordinationFile(t, dst, "archive", "existing data")
	err := osutil.Copy(fs.CopyRangeMethodStandard, src, &swapBeforeCopyOpenFS{Filesystem: dst}, "source", "archive")
	if err == nil {
		t.Fatal("public Copy must refuse to truncate the replaced destination")
	}
	checkCoordinationFile(t, src, "source", "new data")
	checkCoordinationFile(t, dst, "archive", "replacement")
	if runtime.GOOS != "windows" {
		checkCoordinationFile(t, dst, "held-existing", "existing data")
	}
}

var errCoordinationRestoreMode = errors.New("injected restore mode fault")

type restoreModeCoordinationFS struct {
	fs.Filesystem
	prepared bool
}

func (f *restoreModeCoordinationFS) Chmod(name string, mode fs.FileMode) error {
	if name == "." {
		if mode&0o200 != 0 {
			f.prepared = true
		} else if f.prepared {
			return errCoordinationRestoreMode
		}
	}
	return f.Filesystem.Chmod(name, mode)
}

func (f *restoreModeCoordinationFS) Rename(_, _ string) error {
	return errCoordinationInjected
}

func TestRenameCoordinationOperationAndRestoreErrors(t *testing.T) {
	filesystem := coordinationFS()
	putCoordinationFile(t, filesystem, "source", "preserve")
	if err := filesystem.Chmod(".", 0o555); err != nil {
		t.Fatal(err)
	}
	wrapped := &restoreModeCoordinationFS{Filesystem: filesystem}
	err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, wrapped, wrapped, "source", "archive")
	if !errors.Is(err, errCoordinationInjected) || !errors.Is(err, errCoordinationRestoreMode) {
		t.Fatalf("operation and restoration errors must both be reported: %v", err)
	}
	checkCoordinationFile(t, filesystem, "source", "preserve")
	checkCoordinationMissing(t, filesystem, "archive")
}
