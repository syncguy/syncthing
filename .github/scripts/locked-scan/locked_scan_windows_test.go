//go:build windows

package scanner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/sys/windows"
)

// Keep the event sink local to this test; do not replace global logging.
type lockedScanLogger struct {
	events.Logger
	failures atomic.Int32
}

func (l *lockedScanLogger) Log(typ events.EventType, data any) {
	if typ == events.Failure {
		l.failures.Add(1)
	}
	l.Logger.Log(typ, data)
}

type lockedScanResults struct {
	files map[string]protocol.FileInfo
	errs map[string]error
	failures int32
}

func lockedScanRun(t *testing.T, ffs fs.Filesystem, current fakeCurrentFiler, subs []string) lockedScanResults {
	t.Helper()
	logger := &lockedScanLogger{Logger: events.NoopLogger}
	out := lockedScanResults{files: make(map[string]protocol.FileInfo), errs: make(map[string]error)}
	cfg := Config{Folder: t.Name(), Filesystem: ffs, Subs: subs, CurrentFiler: current, Hashers: 1, ProgressTickIntervalS: -1, EventLogger: logger}
	for res := range Walk(context.Background(), cfg) {
		if res.Err != nil {
			if _, ok := out.errs[res.Path]; ok {
				t.Fatalf("duplicate error for %q", res.Path)
			}
			out.errs[res.Path] = res.Err
			continue
		}
		if res.File.Name == "" {
			t.Fatal("unexpected empty file result")
		}
		if _, ok := out.files[res.File.Name]; ok {
			t.Fatalf("duplicate result for %q", res.File.Name)
		}
		out.files[res.File.Name] = res.File
	}
	out.failures = logger.failures.Load()
	return out
}

func lockedScanAssertHash(t *testing.T, got lockedScanResults, name string, want []byte) {
	t.Helper()
	f, ok := got.files[name]
	if !ok {
		t.Fatalf("no successful result for %q; errors=%v", name, got.errs)
	}
	sum := sha256.Sum256(want)
	if f.IsDeleted() || f.Size != int64(len(want)) || len(f.Blocks) != 1 || f.Blocks[0].Size != len(want) || !bytes.Equal(f.Blocks[0].Hash, sum[:]) {
		t.Fatalf("wrong file size or SHA-256 for %q: size=%d blocks=%v", name, f.Size, f.Blocks)
	}
	if err := got.errs[name]; err != nil {
		t.Fatalf("successful file %q also has error %v", name, err)
	}
}

func lockedScanWrite(t *testing.T, h windows.Handle, b []byte) {
	t.Helper()
	var n uint32
	if err := windows.WriteFile(h, b, &n, nil); err != nil || n != uint32(len(b)) {
		t.Fatalf("exclusive write: n=%d err=%v", n, err)
	}
	if err := windows.FlushFileBuffers(h); err != nil {
		t.Fatal(err)
	}
}

func lockedScanAssert32(t *testing.T, err error, op string) {
	t.Helper()
	if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		t.Fatalf("wanted ERROR_SHARING_VIOLATION (32), got %v", err)
	}
	if op != "" {
		var pe *os.PathError
		if !errors.As(err, &pe) || pe.Op != op {
			t.Fatalf("wanted PathError.Op=%q, got %v", op, err)
		}
	}
}

func TestLockedFileScanRegression(t *testing.T) {
	mode := os.Getenv("ST_LOCKED_SCAN_EXPECT")
	if mode == "" {
		mode = "fixed"
	}
	if mode != "rc5" && mode != "rc6" && mode != "fixed" {
		t.Fatalf("invalid expectation %q", mode)
	}
	for _, indexed := range []bool{false, true} {
		label := "new"
		if indexed {
			label = "indexed"
		}
		t.Run(mode+"/"+label, func(t *testing.T) {
			const locked = "locked.TIB"
			const neighbor = "neighbor.txt"
			dir := t.TempDir()
			p := filepath.Join(dir, locked)
			ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, dir, new(fs.OptionDetectCaseConflicts))
			old := []byte("old")
			partial := []byte("incomplete prefix of a synthetic TIB")
			tail := []byte("; final suffix")
			complete := append(append([]byte(nil), partial...), tail...)
			beforeNeighbor := []byte("old neighbor")
			newNeighbor := []byte("a changed neighboring file")
			if err := os.WriteFile(filepath.Join(dir, neighbor), beforeNeighbor, 0o600); err != nil {
				t.Fatal(err)
			}
			if indexed {
				if err := os.WriteFile(p, old, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			initial := lockedScanRun(t, ffs, nil, nil)
			if len(initial.errs) != 0 || initial.failures != 0 {
				t.Fatalf("initial scan errors: %+v", initial)
			}
			lockedScanAssertHash(t, initial, neighbor, beforeNeighbor)
			if indexed {
				lockedScanAssertHash(t, initial, locked, old)
			}
			current := fakeCurrentFiler(initial.files)
			oldIndexed := current[locked]
			if indexed {
				// Guarantee an on-disk size change before acquiring the exclusive handle:
				// Windows can postpone refreshing filename metadata until last close.
				if err := os.WriteFile(p, partial, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ptr, err := windows.UTF16PtrFromString(p)
			if err != nil {
				t.Fatal(err)
			}
			h, err := windows.CreateFile(ptr, windows.GENERIC_WRITE, 0, nil, windows.CREATE_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL, 0)
			if err != nil {
				t.Fatal(err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = windows.CloseHandle(h)
				}
			}()
			lockedScanWrite(t, h, partial)
			if err := os.WriteFile(filepath.Join(dir, neighbor), newNeighbor, 0o600); err != nil {
				t.Fatal(err)
			}
			// Verify the exact API difference independently of Syncthing.
			fi, err := os.Lstat(p)
			if err != nil || !fi.Mode().IsRegular() {
				t.Fatalf("ordinary os.Lstat failed: %v", err)
			}
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			_, rootErr := root.Lstat(locked)
			if err := root.Close(); err != nil {
				t.Fatal(err)
			}
			lockedScanAssert32(t, rootErr, "statat")
			_, fsErr := ffs.Lstat(locked)
			if mode == "rc5" {
				if fsErr != nil {
					t.Fatalf("RC5 BasicFilesystem.Lstat: %v", fsErr)
				}
			} else {
				lockedScanAssert32(t, fsErr, "statat")
			}
			t.Logf("metadata: os.Lstat=OK, root.Lstat=%v, filesystem.Lstat=%v", rootErr, fsErr)
			for _, tc := range []struct{ name, root string }{{"targeted", locked}, {"full", "."}} {
				calls := 0
				var callbackErr error
				walkErr := ffs.Walk(tc.root, func(path string, _ fs.FileInfo, err error) error {
					if path == locked {
						calls++
						callbackErr = err
					}
					return nil
				})
				t.Logf("%s raw Walk: locked callbacks=%d callbackErr=%v returned=%v", tc.name, calls, callbackErr, walkErr)
				if tc.name == "targeted" && mode == "rc6" {
					if calls != 0 {
						t.Fatalf("RC6 targeted Walk unexpectedly called callback %d times", calls)
					}
					lockedScanAssert32(t, walkErr, "statat")
				} else if tc.name == "targeted" && mode == "fixed" {
					// Scanner-level normalization may preserve the direct Walk failure.
					if calls == 0 {
						lockedScanAssert32(t, walkErr, "statat")
					} else if calls == 1 && walkErr == nil {
						lockedScanAssert32(t, callbackErr, "statat")
					} else {
						t.Fatalf("unexpected fixed raw targeted result: callbacks=%d callbackErr=%v walkErr=%v", calls, callbackErr, walkErr)
					}
				} else {
					if calls != 1 || walkErr != nil {
						t.Fatalf("raw walk should visit the locked file once: callbacks=%d error=%v", calls, walkErr)
					}
					if mode == "rc5" {
						if callbackErr != nil {
							t.Fatal(callbackErr)
						}
					} else {
						lockedScanAssert32(t, callbackErr, "statat")
					}
				}
				var subs []string
				if tc.name == "targeted" {
					subs = []string{locked, neighbor}
				}
				got := lockedScanRun(t, ffs, current, subs)
				if _, ok := got.files[locked]; ok {
					t.Fatalf("published partial or deleted file during exclusive write")
				}
				lockedScanAssertHash(t, got, neighbor, newNeighbor)
				if tc.name == "targeted" && mode == "rc6" {
					if got.errs[locked] != nil || got.failures != 1 || len(got.errs) != 0 {
						t.Fatalf("expected RC6 global failure without ScanResult.Err: %+v", got)
					}
				} else {
					lockedScanAssert32(t, got.errs[locked], "")
					if got.failures != 0 || len(got.errs) != 1 {
						t.Fatalf("expected one file-local error, no global Failure: %+v", got)
					}
				}
				t.Logf("%s scanner: locked file-local error=%v, global Failure=%d; neighbor SHA-256 verified", tc.name, got.errs[locked], got.failures)
			}
			if indexed {
				// CurrentFiler is read-only in scanner. Actual database checks are part of acceptance.
				f := current[locked]
				if f.Size != oldIndexed.Size || !bytes.Equal(f.BlocksHash, oldIndexed.BlocksHash) {
					t.Fatal("current generation was altered")
				}
			}
			lockedScanWrite(t, h, tail)
			if err := windows.CloseHandle(h); err != nil {
				t.Fatal(err)
			}
			closed = true
			got := lockedScanRun(t, ffs, current, []string{locked})
			if got.failures != 0 || len(got.errs) != 0 {
				t.Fatalf("released file scan failed: %+v", got)
			}
			lockedScanAssertHash(t, got, locked, complete)
			t.Log("manual scan after close: full final SHA-256 verified")
		})
	}
}
