// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package osutil_test

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/rand"
)

type heldOpenFS struct {
	fs.Filesystem
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *heldOpenFS) Open(name string) (fs.File, error) {
	if name == "source" {
		f.once.Do(func() { close(f.entered) })
		<-f.release
	}
	return f.Filesystem.Open(name)
}

func coordinationFS() fs.Filesystem {
	return fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32)+"?content=true")
}

func putCoordinationFile(t *testing.T, f fs.Filesystem, name, data string) {
	t.Helper()
	if err := fs.WriteFile(f, name, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkCoordinationFile(t *testing.T, f fs.Filesystem, name, data string) {
	t.Helper()
	fd, err := f.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	actual, err := io.ReadAll(fd)
	if err != nil || string(actual) != data {
		t.Fatalf("%q: got %q, err=%v, want %q", name, actual, err, data)
	}
}

func checkCoordinationMissing(t *testing.T, f fs.Filesystem, name string) {
	t.Helper()
	if _, err := f.Lstat(name); !fs.IsNotExist(err) {
		t.Fatalf("%q should be removed, got %v", name, err)
	}
}

func runRenameCoordinationB(src, dst fs.Filesystem, to string, started chan<- struct{}, done chan<- error) {
	close(started)
	done <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, dst, "source", to)
}

func TestRenameCoordinationIndependent(t *testing.T) {
	for _, cross := range []bool{false, true} {
		name := "same-volume-rename"
		if cross {
			name = "independent-archive-copy"
		}
		t.Run(name, func(t *testing.T) {
			aSrc, aDst := coordinationFS(), coordinationFS()
			bSrc := coordinationFS()
			bDst := bSrc
			if cross {
				bDst = coordinationFS()
			}
			putCoordinationFile(t, aSrc, "source", "old image A")
			putCoordinationFile(t, bSrc, "source", "old image B")

			held := &heldOpenFS{Filesystem: aSrc, entered: make(chan struct{}), release: make(chan struct{})}
			var release sync.Once
			defer release.Do(func() { close(held.release) })
			aDone, bDone := make(chan error, 1), make(chan error, 1)
			go func() {
				aDone <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, held, aDst, "source", "archive")
			}()
			select {
			case <-held.entered:
			case err := <-aDone:
				t.Fatalf("A did not enter fallback copy: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("A did not reach copy barrier")
			}
			started := make(chan struct{})
			go runRenameCoordinationB(bSrc, bDst, "archive", started, bDone)
			<-started

			// A is held at Open, after the fast rename paths have failed.
			// See either B finish, or a stack proving B is blocked on the
			// old global mutex. A timeout is only a failure guard.
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			poll := time.NewTicker(time.Millisecond)
			defer poll.Stop()
			blocked := false
			var bErr error
			waiting := true
			for waiting {
				select {
				case bErr = <-bDone:
					waiting = false
				case <-poll.C:
					buf := make([]byte, 256<<10)
					n := runtime.Stack(buf, true)
					for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
						if strings.Contains(stack, "runRenameCoordinationB(") &&
							strings.Contains(stack, "osutil.RenameOrCopy(") &&
							strings.Contains(stack, "osutil.go:28") &&
							(strings.Contains(stack, "sync.(*Mutex).Lock(") || strings.Contains(stack, "sync.(*Mutex).lockSlow(")) {
							t.Logf("B blocked inside RenameOrCopy with A held:\n%s", stack)
							blocked = true
							waiting = false
							break
						}
					}
				case <-deadline.C:
					t.Fatal("B neither finished nor yielded an identifiable old-lock stack")
				}
			}
			release.Do(func() { close(held.release) })
			if blocked {
				select {
				case bErr = <-bDone:
				case <-time.After(10 * time.Second):
					t.Fatal("B stuck after releasing A")
				}
			}
			if bErr != nil {
				t.Fatal(bErr)
			}
			select {
			case err := <-aDone:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("A stuck after release")
			}
			checkCoordinationFile(t, aDst, "archive", "old image A")
			checkCoordinationFile(t, bDst, "archive", "old image B")
			checkCoordinationMissing(t, aSrc, "source")
			checkCoordinationMissing(t, bSrc, "source")
			if blocked {
				t.Fatal("independent B had to wait for A to release the global lock")
			}
			t.Log("B completed before A's copy barrier was released")
		})
	}
}

func basicCoordinationFS(t *testing.T) fs.Filesystem {
	t.Helper()
	return fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
}

func waitCoordinationResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("operation did not finish")
		return nil
	}
}

func startCoordinationHold(t *testing.T, src, dst fs.Filesystem, copying bool) (func(), <-chan error) {
	t.Helper()
	held := &heldOpenFS{Filesystem: src, entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	done := make(chan error, 1)
	go func() {
		if copying {
			done <- osutil.Copy(fs.CopyRangeMethodStandard, held, dst, "source", "archive")
		} else {
			done <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, held, dst, "source", "archive")
		}
	}()
	select {
	case <-held.entered:
	case err := <-done:
		t.Fatalf("A did not enter copy: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("A did not reach copy barrier")
	}
	return release, done
}

func startCoordinationB(src, dst fs.Filesystem) <-chan error {
	return startCoordinationBTo(src, dst, "archive")
}

func startCoordinationBTo(src, dst fs.Filesystem, to string) <-chan error {
	started, done := make(chan struct{}), make(chan error, 1)
	go runRenameCoordinationB(src, dst, to, started, done)
	<-started
	return done
}

func waitCoordinationBlocked(t *testing.T, done <-chan error) {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("conflicting operation finished before A released: %v", err)
		case <-poll.C:
			buf := make([]byte, 256<<10)
			n := runtime.Stack(buf, true)
			for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
				if strings.Contains(stack, "runRenameCoordinationB(") &&
					strings.Contains(stack, "renameCoordinator).") &&
					strings.Contains(stack, "sync.(*Cond).Wait(") {
					t.Log("conflicting B is waiting in the resource coordinator")
					return
				}
			}
		case <-deadline.C:
			t.Fatal("could not observe a coordinator wait")
		}
	}
}

func TestRenameCoordinationBasicIndependent(t *testing.T) {
	for _, cross := range []bool{false, true} {
		name := "same-volume-rename"
		if cross {
			name = "independent-archive-copy"
		}
		t.Run(name, func(t *testing.T) {
			aSrc, aDst := basicCoordinationFS(t), coordinationFS()
			bSrc := basicCoordinationFS(t)
			bDst := bSrc
			if cross {
				bDst = coordinationFS()
			}
			putCoordinationFile(t, aSrc, "source", "physical A")
			putCoordinationFile(t, bSrc, "source", "physical B")
			release, aDone := startCoordinationHold(t, aSrc, aDst, false)
			if err := waitCoordinationResult(t, startCoordinationB(bSrc, bDst)); err != nil {
				t.Fatal(err)
			}
			t.Log("B completed before A released, with handle-backed basic FS identities")
			release()
			if err := waitCoordinationResult(t, aDone); err != nil {
				t.Fatal(err)
			}
			checkCoordinationFile(t, aDst, "archive", "physical A")
			checkCoordinationFile(t, bDst, "archive", "physical B")
			checkCoordinationMissing(t, aSrc, "source")
			checkCoordinationMissing(t, bSrc, "source")
		})
	}
}

func TestRenameCoordinationConflict(t *testing.T) {
	t.Run("source", func(t *testing.T) {
		aSrc, aDst, bDst := basicCoordinationFS(t), coordinationFS(), coordinationFS()
		putCoordinationFile(t, aSrc, "source", "same source")
		release, aDone := startCoordinationHold(t, aSrc, aDst, false)
		bDone := startCoordinationB(aSrc, bDst)
		waitCoordinationBlocked(t, bDone)
		release()
		if err := waitCoordinationResult(t, aDone); err != nil {
			t.Fatal(err)
		}
		if err := waitCoordinationResult(t, bDone); err == nil {
			t.Fatal("B should fail because A consumed the shared source")
		}
		checkCoordinationFile(t, aDst, "archive", "same source")
		checkCoordinationMissing(t, bDst, "archive")
	})
	t.Run("destination", func(t *testing.T) {
		aSrc, bSrc, shared := basicCoordinationFS(t), basicCoordinationFS(t), coordinationFS()
		putCoordinationFile(t, aSrc, "source", "A")
		putCoordinationFile(t, bSrc, "source", "B")
		release, aDone := startCoordinationHold(t, aSrc, shared, false)
		bDone := startCoordinationB(bSrc, shared)
		waitCoordinationBlocked(t, bDone)
		release()
		if err := waitCoordinationResult(t, aDone); err != nil {
			t.Fatal(err)
		}
		if err := waitCoordinationResult(t, bDone); err != nil {
			t.Fatal(err)
		}
		checkCoordinationFile(t, shared, "archive", "B")
		checkCoordinationMissing(t, aSrc, "source")
		checkCoordinationMissing(t, bSrc, "source")
	})
	t.Run("opposite-order", func(t *testing.T) {
		x, y := coordinationFS(), coordinationFS()
		putCoordinationFile(t, x, "source", "X")
		putCoordinationFile(t, y, "source", "Y")
		release, aDone := startCoordinationHold(t, x, y, false)
		bDone := startCoordinationB(y, x)
		waitCoordinationBlocked(t, bDone)
		release()
		if err := waitCoordinationResult(t, aDone); err != nil {
			t.Fatal(err)
		}
		if err := waitCoordinationResult(t, bDone); err != nil {
			t.Fatal(err)
		}
		checkCoordinationFile(t, y, "archive", "X")
		checkCoordinationFile(t, x, "archive", "Y")
		checkCoordinationMissing(t, x, "source")
		checkCoordinationMissing(t, y, "source")
	})
}

func TestRenameCoordinationParentPermissions(t *testing.T) {
	aSrc, bSrc, dst := basicCoordinationFS(t), basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, aSrc, "source", "copy")
	putCoordinationFile(t, bSrc, "source", "rename")
	if err := dst.Chmod(".", 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dst.Chmod(".", 0o700) })
	before, err := dst.Stat(".")
	if err != nil {
		t.Fatal(err)
	}
	release, aDone := startCoordinationHold(t, aSrc, dst, true)
	// A holds the shared destination directory while Copy prepares it.
	// For B, use another filename in that directory, not a shared file.
	bDone := startCoordinationBTo(bSrc, dst, "other")
	waitCoordinationBlocked(t, bDone)
	release()
	if err := waitCoordinationResult(t, aDone); err != nil {
		t.Fatal(err)
	}
	if err := waitCoordinationResult(t, bDone); err != nil {
		t.Fatal(err)
	}
	after, err := dst.Stat(".")
	if err != nil || after.Mode() != before.Mode() {
		t.Fatalf("parent permissions changed: before %v after %v err %v", before.Mode(), after, err)
	}
	checkCoordinationFile(t, dst, "archive", "copy")
	checkCoordinationFile(t, dst, "other", "rename")
	checkCoordinationFile(t, aSrc, "source", "copy")
	checkCoordinationMissing(t, bSrc, "source")
}

func TestRenameCoordinationHardlinkAlias(t *testing.T) {
	src, dst := basicCoordinationFS(t), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "do not truncate")
	if err := os.Link(filepath.Join(src.URI(), "source"), filepath.Join(dst.URI(), "archive")); err != nil {
		t.Skipf("hard link unavailable: %v", err)
	}
	for _, copying := range []bool{false, true} {
		var err error
		if copying {
			err = osutil.Copy(fs.CopyRangeMethodStandard, src, dst, "source", "archive")
		} else {
			err = osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, dst, "source", "archive")
		}
		if err == nil {
			t.Fatal("hardlink alias should be refused before destructive preparation")
		}
		checkCoordinationFile(t, src, "source", "do not truncate")
		checkCoordinationFile(t, dst, "archive", "do not truncate")
	}
}

func TestRenameCoordinationParentAlias(t *testing.T) {
	for _, kind := range []string{"symlink", "case"} {
		t.Run(kind, func(t *testing.T) {
			src, dst, secondDst := basicCoordinationFS(t), coordinationFS(), coordinationFS()
			putCoordinationFile(t, src, "source", "source via alias")
			var aliasPath string
			switch kind {
			case "symlink":
				aliasPath = filepath.Join(t.TempDir(), "alias")
				if err := os.Symlink(src.URI(), aliasPath); err != nil {
					t.Skipf("directory symlink unavailable: %v", err)
				}
			case "case":
				if runtime.GOOS != "windows" {
					t.Skip("Windows case variant")
				}
				aliasPath = strings.ToUpper(src.URI())
				if _, err := os.Stat(aliasPath); err != nil {
					t.Skipf("case-insensitive alias unavailable: %v", err)
				}
			}
			alias := fs.NewFilesystem(fs.FilesystemTypeBasic, aliasPath)
			release, aDone := startCoordinationHold(t, src, dst, false)
			bDone := startCoordinationB(alias, secondDst)
			waitCoordinationBlocked(t, bDone)
			release()
			if err := waitCoordinationResult(t, aDone); err != nil {
				t.Fatal(err)
			}
			if err := waitCoordinationResult(t, bDone); err == nil {
				t.Fatal("alias source was already consumed")
			}
			checkCoordinationFile(t, dst, "archive", "source via alias")
			checkCoordinationMissing(t, secondDst, "archive")
		})
	}
}

var errCoordinationInjected = errors.New("injected copy fault")

type faultCoordinationFS struct {
	fs.Filesystem
	fault string
}

func (f *faultCoordinationFS) Open(name string) (fs.File, error) {
	if f.fault == "open" {
		return nil, errCoordinationInjected
	}
	fd, err := f.Filesystem.Open(name)
	if err != nil {
		return nil, err
	}
	return &faultCoordinationFile{File: fd, fault: f.fault}, nil
}

func (f *faultCoordinationFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	if flags&fs.OptExclusive != 0 && f.fault == "create" {
		return nil, errCoordinationInjected
	}
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	return &faultCoordinationFile{File: fd, fault: f.fault}, nil
}

func (f *faultCoordinationFS) Remove(name string) error {
	if f.fault == "remove" && name == "source" {
		return errCoordinationInjected
	}
	return f.Filesystem.Remove(name)
}

type faultCoordinationFile struct {
	fs.File
	fault string
}

func (f *faultCoordinationFile) ReadAt(p []byte, off int64) (int, error) {
	switch f.fault {
	case "read":
		return 0, errCoordinationInjected
	case "short-read":
		return f.File.ReadAt(p[:1], off)
	case "full-eof":
		n, err := f.File.ReadAt(p, off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return f.File.ReadAt(p, off)
}

func (f *faultCoordinationFile) WriteAt(p []byte, off int64) (int, error) {
	switch f.fault {
	case "write":
		n, err := f.File.WriteAt(p[:1], off)
		return n, errors.Join(err, errCoordinationInjected)
	case "short":
		return f.File.WriteAt(p[:1], off)
	}
	return f.File.WriteAt(p, off)
}

func (f *faultCoordinationFile) Close() error {
	err := f.File.Close()
	if f.fault == "close" {
		return errors.Join(err, errCoordinationInjected)
	}
	return err
}

func TestRenameCoordinationCopyFailures(t *testing.T) {
	for _, fault := range []string{"open", "read", "short-read", "source-close", "create", "write", "short", "destination-close", "remove"} {
		t.Run(fault, func(t *testing.T) {
			src, dst := coordinationFS(), coordinationFS()
			putCoordinationFile(t, src, "source", "preserve me")
			putCoordinationFile(t, dst, "unrelated", "untouched")
			var a, b fs.Filesystem = src, dst
			switch fault {
			case "open", "read", "short-read", "remove":
				a = &faultCoordinationFS{Filesystem: src, fault: fault}
			case "source-close":
				a = &faultCoordinationFS{Filesystem: src, fault: "close"}
			case "destination-close":
				b = &faultCoordinationFS{Filesystem: dst, fault: "close"}
			default:
				b = &faultCoordinationFS{Filesystem: dst, fault: fault}
			}
			err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, a, b, "source", "archive")
			if fault == "short-read" {
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("short read not detected, err=%v", err)
				}
			} else if fault == "short" {
				if !errors.Is(err, io.ErrShortWrite) {
					t.Fatalf("short write not detected, err=%v", err)
				}
			} else if !errors.Is(err, errCoordinationInjected) {
				t.Fatalf("fault %q not propagated: %v", fault, err)
			}
			checkCoordinationFile(t, src, "source", "preserve me")
			checkCoordinationFile(t, dst, "unrelated", "untouched")
			if fault == "remove" {
				checkCoordinationFile(t, dst, "archive", "preserve me")
			} else {
				checkCoordinationMissing(t, dst, "archive")
			}
			// Reusing the same endpoints proves the lease was released.
			if err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, dst, "source", "archive"); err != nil {
				t.Fatal(err)
			}
			checkCoordinationFile(t, dst, "archive", "preserve me")
			checkCoordinationMissing(t, src, "source")
		})
	}
}

type replaceSourceFS struct {
	fs.Filesystem
}

func (f *replaceSourceFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil {
		return nil, err
	}
	fi, err := fd.Stat()
	if err != nil {
		_ = fd.Close()
		return nil, err
	}
	return &replaceOnCloseFile{File: fd, replace: func() error {
		if err := f.Filesystem.Rename(name, "held-original"); err != nil {
			return err
		}
		if err := fs.WriteFile(f.Filesystem, name, []byte("replacement"), 0o600); err != nil {
			return err
		}
		return f.Filesystem.Chtimes(name, fi.ModTime(), fi.ModTime())
	}}, nil
}

type replaceOnCloseFile struct {
	fs.File
	replace func() error
}

func (f *replaceOnCloseFile) Close() error {
	if err := f.File.Close(); err != nil {
		return err
	}
	return f.replace()
}

func TestRenameCoordinationSourceReplacement(t *testing.T) {
	src, dst := basicCoordinationFS(t), coordinationFS()
	putCoordinationFile(t, src, "source", "old content")
	err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, &replaceSourceFS{src}, dst, "source", "archive")
	if err == nil || !strings.Contains(err.Error(), "replaced during copy") {
		t.Fatalf("expected identity mismatch, got %v", err)
	}
	checkCoordinationFile(t, src, "source", "replacement")
	checkCoordinationFile(t, src, "held-original", "old content")
	checkCoordinationFile(t, dst, "archive", "old content")
}

func TestRenameCoordinationParallel(t *testing.T) {
	const count = 24
	aSrc, aDst := basicCoordinationFS(t), coordinationFS()
	putCoordinationFile(t, aSrc, "source", "held A")
	release, aDone := startCoordinationHold(t, aSrc, aDst, false)
	type work struct {
		src, dst fs.Filesystem
		data     string
	}
	batch := make([]work, count)
	done := make(chan error, count)
	for i := range batch {
		batch[i] = work{coordinationFS(), coordinationFS(), rand.String(16)}
		putCoordinationFile(t, batch[i].src, "source", batch[i].data)
	}
	for _, item := range batch {
		go func() {
			done <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, item.src, item.dst, "source", "archive")
		}()
	}
	for range batch {
		if err := waitCoordinationResult(t, done); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("all 24 independent operations completed with A still held")
	release()
	if err := waitCoordinationResult(t, aDone); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, aDst, "archive", "held A")
	checkCoordinationMissing(t, aSrc, "source")
	for _, item := range batch {
		checkCoordinationFile(t, item.dst, "archive", item.data)
		checkCoordinationMissing(t, item.src, "source")
	}
}

type unknownCoordinationFS struct{ fs.Filesystem }

func (*unknownCoordinationFS) Type() fs.FilesystemType {
	return fs.FilesystemType("unknown-for-test")
}

func TestRenameCoordinationUnknownExclusive(t *testing.T) {
	src, dst, bSrc, bDst := coordinationFS(), coordinationFS(), coordinationFS(), coordinationFS()
	putCoordinationFile(t, src, "source", "A")
	putCoordinationFile(t, bSrc, "source", "B")
	a := &unknownCoordinationFS{src}
	release, aDone := startCoordinationHold(t, a, dst, true)
	bDone := startCoordinationB(bSrc, bDst)
	waitCoordinationBlocked(t, bDone)
	release()
	if err := waitCoordinationResult(t, aDone); err != nil {
		t.Fatal(err)
	}
	if err := waitCoordinationResult(t, bDone); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, src, "source", "A")
	checkCoordinationFile(t, dst, "archive", "A")
	checkCoordinationFile(t, bDst, "archive", "B")
	checkCoordinationMissing(t, bSrc, "source")
}

type replaceDestinationFS struct {
	fs.Filesystem
}

func (f *replaceDestinationFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	if flags&fs.OptExclusive == 0 {
		return fd, nil
	}
	return &replaceDestinationFile{File: fd, replace: func(fi fs.FileInfo) error {
		if err := f.Filesystem.Rename(name, "held-archive"); err != nil {
			return err
		}
		if err := fs.WriteFile(f.Filesystem, name, []byte("replacement"), 0o600); err != nil {
			return err
		}
		return f.Filesystem.Chtimes(name, fi.ModTime(), fi.ModTime())
	}}, nil
}

type replaceDestinationFile struct {
	fs.File
	replace func(fs.FileInfo) error
}

func (f *replaceDestinationFile) Close() error {
	fi, err := f.File.Stat()
	if err != nil {
		_ = f.File.Close()
		return err
	}
	if err := f.File.Close(); err != nil {
		return err
	}
	if err := f.replace(fi); err != nil {
		return err
	}
	return errCoordinationInjected
}

func TestRenameCoordinationDestinationReplacement(t *testing.T) {
	src, dst := coordinationFS(), basicCoordinationFS(t)
	putCoordinationFile(t, src, "source", "old content")
	err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, &replaceDestinationFS{dst}, "source", "archive")
	if !errors.Is(err, errCoordinationInjected) || !strings.Contains(err.Error(), "replaced during copy") {
		t.Fatalf("expected close fault and identity mismatch, got %v", err)
	}
	checkCoordinationFile(t, src, "source", "old content")
	checkCoordinationFile(t, dst, "archive", "replacement")
	checkCoordinationFile(t, dst, "held-archive", "old content")
}

func TestRenameCoordinationFullEOF(t *testing.T) {
	src, dst := coordinationFS(), coordinationFS()
	putCoordinationFile(t, src, "source", "entire read with EOF")
	f := &faultCoordinationFS{Filesystem: src, fault: "full-eof"}
	if err := osutil.RenameOrCopy(fs.CopyRangeMethodStandard, f, dst, "source", "archive"); err != nil {
		t.Fatal(err)
	}
	checkCoordinationFile(t, dst, "archive", "entire read with EOF")
	checkCoordinationMissing(t, src, "source")
}
