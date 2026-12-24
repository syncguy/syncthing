// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package osutil_test

import (
	"io"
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

func runRenameCoordinationB(src, dst fs.Filesystem, started chan<- struct{}, done chan<- error) {
	close(started)
	done <- osutil.RenameOrCopy(fs.CopyRangeMethodStandard, src, dst, "source", "archive")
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
			go runRenameCoordinationB(bSrc, bDst, started, bDone)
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
