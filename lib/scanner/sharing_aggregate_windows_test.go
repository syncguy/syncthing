// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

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
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/sys/windows"
)

// scanAggregateOneShotFS injects only the first metadata request for an
// existing directory. All real renames and subsequent traversal go through
// the underlying filesystem on NTFS. No production hook is required.
type scanAggregateOneShotFS struct {
	fs.Filesystem
	name     string
	injected atomic.Bool
}

func (f *scanAggregateOneShotFS) Lstat(name string) (fs.FileInfo, error) {
	if name == f.name && f.injected.CompareAndSwap(false, true) {
		return nil, &os.PathError{Op: "statat", Path: name, Err: windows.ERROR_SHARING_VIOLATION}
	}
	return f.Filesystem.Lstat(name)
}

type scanAggregateLogger struct {
	events.Logger
	failures atomic.Int32
}

func (l *scanAggregateLogger) Log(typ events.EventType, data any) {
	if typ == events.Failure {
		l.failures.Add(1)
	}
	l.Logger.Log(typ, data)
}

type scanAggregateResults struct {
	files    map[string]protocol.FileInfo
	errs     map[string]error
	fullWalk int
	failures int32
	renamed  []string
}

func scanAggregateRun(t *testing.T, ffs fs.Filesystem, current fakeCurrentFiler, reportFull bool) scanAggregateResults {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	logger := &scanAggregateLogger{Logger: events.NoopLogger}
	got := scanAggregateResults{files: make(map[string]protocol.FileInfo), errs: make(map[string]error)}
	cfg := Config{
		Folder:                t.Name(),
		Filesystem:            ffs,
		CurrentFiler:          current,
		AutoNormalize:         true,
		Hashers:               1,
		ProgressTickIntervalS: -1,
		EventLogger:           logger,
		ReportFullWalk:        reportFull,
	}
	// Intentionally leave OutcomePaths empty, like an aggregate retry.
	cfg.ReportRenamedDirectories = true
	for res := range Walk(ctx, cfg) {
		switch {
		case res.Err != nil:
			if _, exists := got.errs[res.Path]; exists {
				t.Errorf("duplicate scan error: %q", res.Path)
			}
			got.errs[res.Path] = res.Err
		case res.Outcome == ScanOutcomeFullWalk:
			got.fullWalk++
		case res.Outcome == ScanOutcomeRenamedDirectory:
			got.renamed = append(got.renamed, res.Path)
		case res.Outcome != ScanOutcomeNone:
			t.Errorf("unexpected path outcome: %+v", res)
		default:
			if res.File.Name == "" {
				t.Error("empty file result")
				continue
			}
			if _, exists := got.files[res.File.Name]; exists {
				t.Errorf("duplicate scan result: %q", res.File.Name)
			}
			got.files[res.File.Name] = res.File
		}
	}
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	got.failures = logger.failures.Load()
	// Simulate successful persistence of emitted files between scanner
	// passes; actual queue/SQLite persistence is checked by model acceptance.
	for name, fi := range got.files {
		current[name] = fi
	}
	return got
}

func scanAggregateAssertMoved(t *testing.T, root, old, new string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(root, old)); !os.IsNotExist(err) {
		t.Fatalf("old physical name %q still present or inaccessible: %v", old, err)
	}
	fi, err := os.Lstat(filepath.Join(root, new))
	if err != nil || !fi.IsDir() {
		t.Fatalf("normalized directory %q missing: %v", new, err)
	}
}

func scanAggregateAssertHash(t *testing.T, fi protocol.FileInfo, exists bool, data []byte) {
	t.Helper()
	sum := sha256.Sum256(data)
	if !exists || fi.IsDeleted() || fi.Size != int64(len(data)) || len(fi.Blocks) != 1 || fi.Blocks[0].Offset != 0 || fi.Blocks[0].Size != len(data) || !bytes.Equal(fi.Blocks[0].Hash, sum[:]) {
		t.Fatalf("expected one complete block with reference SHA-256; exists=%v fi=%+v", exists, fi)
	}
}

func TestSharingRetryAggregateDirectoryNormalization(t *testing.T) {
	const outerRaw = "e\u0301"
	const outerNFC = "\u00e9"
	const innerRaw = "A\u030a"
	const innerNFC = "\u00c5"
	const leaf = "archive.TIB"
	root := t.TempDir()
	rawNested := filepath.Join(outerRaw, innerRaw)
	finalNested := filepath.Join(outerNFC, innerNFC)
	finalLeaf := filepath.Join(finalNested, leaf)
	data := []byte("synthetic TIB in two separately normalized directory levels")

	if err := os.MkdirAll(filepath.Join(root, rawNested), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, rawNested, leaf), data, 0o600); err != nil {
		t.Fatal(err)
	}
	// The assertion deliberately fails if the filesystem aliases NFC/NFD:
	// then it would not reproduce the old-path traversal defect.
	if _, err := os.Lstat(filepath.Join(root, outerNFC)); !os.IsNotExist(err) {
		t.Fatalf("expected distinct physical NFD/NFC names: %v", err)
	}
	realFS := fs.NewFilesystem(fs.FilesystemTypeBasic, root, new(fs.OptionDetectCaseConflicts))
	injectedFS := &scanAggregateOneShotFS{Filesystem: realFS, name: outerRaw}
	// The outer walk uses the injected Lstat; realFS retains all normal
	// case, confinement, directory enumeration, and rename operations.
	walkingFS := fs.NewWalkFilesystem(injectedFS)
	current := make(fakeCurrentFiler)

	first := scanAggregateRun(t, walkingFS, current, false)
	if !injectedFS.injected.Load() || !errors.Is(first.errs[outerRaw], windows.ERROR_SHARING_VIOLATION) || len(first.errs) != 1 || len(first.files) != 0 || first.fullWalk != 0 || first.failures != 0 || len(first.renamed) != 0 {
		t.Fatalf("expected one child directory metadata denial and no global warning: %+v", first)
	}
	if _, err := os.Lstat(filepath.Join(root, rawNested, leaf)); err != nil {
		t.Fatal(err)
	}
	t.Log("injected Lstat code 32 at raw outer directory; aggregate retry would be pending")

	// The simulated model now holds the aggregate ticket ".", and requests
	// the FullWalk marker to decide whether it can complete that ticket.
	for _, tc := range []struct {
		old string
		new string
	}{
		{outerRaw, outerNFC},
		{filepath.Join(outerNFC, innerRaw), finalNested},
	} {
		got := scanAggregateRun(t, walkingFS, current, true)
		scanAggregateAssertMoved(t, root, tc.old, tc.new)
		if len(got.errs) != 0 || got.failures != 0 {
			t.Fatalf("unexpected error while normalizing directory: %+v", got)
		}
		if fi, ok := got.files[tc.new]; !ok || !fi.IsDirectory() {
			t.Fatalf("renamed directory not emitted: %q", tc.new)
		}
		if _, ok := got.files[finalLeaf]; ok {
			t.Fatal("fixture unexpectedly descended old renamed path")
		}
		if got.fullWalk != 0 {
			t.Fatalf("false FullWalk completion after actual directory rename %q -> %q, descendants unvisited", tc.old, tc.new)
		}
		if len(got.renamed) != 1 || got.renamed[0] != tc.new {
			t.Fatalf("expected canonical rename prefix %q with empty OutcomePaths, got %v", tc.new, got.renamed)
		}
		t.Logf("actual directory rename %q -> %q: no FullWalk marker; aggregate retry remains", tc.old, tc.new)
	}
	last := scanAggregateRun(t, walkingFS, current, true)
	if len(last.errs) != 0 || last.failures != 0 || last.fullWalk != 1 || len(last.renamed) != 0 {
		t.Fatalf("complete canonical traversal should emit exactly one FullWalk: %+v", last)
	}
	fi, ok := last.files[finalLeaf]
	scanAggregateAssertHash(t, fi, ok, data)
	t.Log("both directory levels normalized, descendant SHA-256 verified, FullWalk can now complete aggregate retry")

	// A normal file needs no extra pass.
	if err := os.WriteFile(filepath.Join(root, "ordinary.TIB"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	control := scanAggregateRun(t, walkingFS, current, true)
	ordinary, ok := control.files["ordinary.TIB"]
	scanAggregateAssertHash(t, ordinary, ok, data)
	if len(control.errs) != 0 || control.failures != 0 || control.fullWalk != 1 || len(control.renamed) != 0 {
		t.Fatalf("ordinary canonical file should finish in one pass: %+v", control)
	}
}

// A whole-root sharing violation is not the same operational diagnosis as a
// locked descendant. Exercise both paths by which Walk can report failure:
// before the first callback and through a root callback (including DirNames
// failing after a successful root Lstat).
type scanAggregateRootFailureFS struct {
	fs.Filesystem
	when string
}

func (f *scanAggregateRootFailureFS) Walk(root string, visit fs.WalkFunc) error {
	if root != "." {
		return f.Filesystem.Walk(root, visit)
	}
	err := &os.PathError{Op: "statat", Path: root, Err: windows.ERROR_SHARING_VIOLATION}
	switch f.when {
	case "before-callback":
		return err
	case "root-callback":
		return visit(root, nil, err)
	case "after-root-seen":
		info, statErr := f.Filesystem.Lstat(root)
		if statErr != nil {
			return statErr
		}
		if visitErr := visit(root, info, nil); visitErr != nil {
			return visitErr
		}
		return visit(root, info, err)
	default:
		panic("invalid root failure injection")
	}
}

func TestSharingRetryRootSharingDiagnostic(t *testing.T) {
	for _, when := range []string{"before-callback", "root-callback", "after-root-seen"} {
		t.Run(when, func(t *testing.T) {
			realFS := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir(), new(fs.OptionDetectCaseConflicts))
			ffs := &scanAggregateRootFailureFS{Filesystem: realFS, when: when}
			got := scanAggregateRun(t, ffs, make(fakeCurrentFiler), true)
			if len(got.files) != 0 || len(got.errs) != 1 || !errors.Is(got.errs["."], windows.ERROR_SHARING_VIOLATION) || got.failures != 1 || got.fullWalk != 0 {
				t.Fatalf("root sharing violation requires one local retry error, one global Failure, and no FullWalk: %+v", got)
			}
		})
	}
}
