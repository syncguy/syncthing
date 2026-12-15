// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows && cgo

package model

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/versioner"
)

func audit053Versioner(t *testing.T, f *sendReceiveFolder, kind string) versioner.Versioner {
	t.Helper()
	cfg := f.FolderConfiguration
	cfg.Versioning.Type = kind
	cfg.Versioning.Params = map[string]string{"keep": "5", "cleanoutDays": "1", "maxAge": "86400"}
	f.FolderConfiguration = cfg
	v, err := versioner.New(cfg)
	must(t, err)
	f.versioner = v
	return v
}

func audit053ArchiveContains(t *testing.T, root string, data []byte) bool {
	t.Helper()
	found := false
	must(t, filepath.WalkDir(filepath.Join(root, "files", ".stversions"), func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			found = found || bytes.Equal(content, data)
		}
		return nil
	}))
	return found
}

func TestAudit053WindowsManualRestoreRecovery(t *testing.T) {
	const name = "image"
	previous, current := []byte("archive generation"), []byte("current generation")
	if root := os.Getenv("ST_AUDIT053_RESTORE_ROOT"); root != "" {
		kind, at := os.Getenv("ST_AUDIT053_RESTORE_KIND"), os.Getenv("ST_AUDIT053_RESTORE_AT")
		f, database := stage10NativeFolder(t, root)
		v := audit053Versioner(t, f, kind)
		must(t, f.FolderConfiguration.CreateMarker())
		old := time.Unix(1700000000, 0)
		writeFile(t, f.mtimefs, name, previous)
		must(t, f.mtimefs.Chtimes(name, old, old))
		must(t, v.Archive(name))
		if kind == "trashcan" {
			must(t, os.Chtimes(filepath.Join(root, "files", ".stversions", name), old, old))
		}
		versions, err := v.GetVersions()
		must(t, err)
		if len(versions[name]) != 1 {
			t.Fatal("missing archived version")
		}
		writeFile(t, f.mtimefs, name, current)
		must(t, f.mtimefs.Chtimes(name, old, old))
		must(t, f.scanSubdirs(t.Context(), nil))
		key := restoreIntentKey(f.folderID, name)
		saves := 0
		_, err = versioner.RestoreWithJournal(t.Context(), v, name, versions[name][0].VersionTime,
			func(data []byte) error {
				if err := database.PutKV(key, data); err != nil {
					return err
				}
				saves++
				if at == "copying" && saves == 1 || at == "prepared" && saves == 2 || at == "backup" && saves == 3 {
					stage10ExitAt("manual-restore-" + at)
				}
				return nil
			}, func() error {
				if at == "committed" {
					stage10ExitAt("manual-restore-committed")
				}
				return database.DeleteKV(key)
			})
		must(t, err)
		t.Fatal("manual restore boundary was not reached")
	}

	for _, kind := range []string{"simple", "staggered", "trashcan"} {
		for _, mode := range []string{"copying", "prepared", "backup", "committed", "ambiguous"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				root := t.TempDir()
				exe, err := os.Executable()
				must(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				at := mode
				if mode == "ambiguous" {
					at = "backup"
				}
				cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit053WindowsManualRestoreRecovery$", "-test.v")
				cmd.Env = append(os.Environ(), "ST_AUDIT053_RESTORE_ROOT="+root,
					"ST_AUDIT053_RESTORE_KIND="+kind, "ST_AUDIT053_RESTORE_AT="+at)
				output, err := cmd.CombinedOutput()
				t.Logf("child output:\n%s", output)
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
					t.Fatalf("child did not reach %s: %v", at, err)
				}
				f, database := stage10NativeFolder(t, root)
				audit053Versioner(t, f, kind)
				key := restoreIntentKey(f.folderID, name)
				pending := func() bool {
					it, errFn := database.PrefixKV(restoreIntentPrefix(f.folderID))
					found := false
					for entry := range it {
						if entry.Key == key {
							found = true
						}
					}
					must(t, errFn())
					return found
				}
				if !pending() {
					t.Fatal("crash lost restore intent")
				}
				if mode == "ambiguous" {
					// Retain all generations; an invalid prepared copy
					// must block recovery and version cleanup.
					temp := fs.TempName(name + ".restore")
					bad := []byte("substituted")
					writeFile(t, f.mtimefs, temp, bad)
					if err := f.reconcileBeforeMutation(t.Context()); err == nil {
						t.Fatal("modified prepared restore accepted")
					}
					f.versionCleanupInterval = time.Hour
					f.versionCleanupTimer = time.NewTimer(time.Hour)
					t.Cleanup(func() { f.versionCleanupTimer.Stop() })
					f.versionCleanupTimerFired(t.Context())
					if !pending() || !audit053ArchiveContains(t, root, previous) || !audit053ArchiveContains(t, root, current) {
						t.Fatal("ambiguous recovery or cleanup lost an archived generation")
					}
					must(t, equalContents(f.mtimefs, temp, bad))
					t.Log("AUDIT053 manual restore ambiguity: journal and both archives retained; cleanup blocked")
					return
				}
				basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || basis.IsDeleted() || len(basis.Blocks) != 1 {
					t.Fatal("missing old indexed generation")
				}
				must(t, f.reconcileBeforeMutation(t.Context()))
				want, archived := previous, current
				if mode == "prepared" || mode == "copying" {
					want, archived = current, previous
				}
				must(t, equalContents(f.mtimefs, name, want))
				if !audit053ArchiveContains(t, root, archived) || pending() {
					t.Fatal("manual restore recovery lost retained bytes or journal")
				}
				must(t, f.reconcileBeforeMutation(t.Context()))
				must(t, equalContents(f.mtimefs, name, want))
				if pending() {
					t.Fatal("manual restore recovery not idempotent")
				}
				must(t, f.scanSubdirs(t.Context(), nil))
				local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				h := sha256.Sum256(want)
				if !ok || local.IsInvalid() || len(local.Blocks) != 1 || !bytes.Equal(local.Blocks[0].Hash, h[:]) {
					t.Fatal("056-B: working bytes and SQLite block list differ")
				}
				rollback := mode == "prepared" || mode == "copying"
				if local.Version.Equal(basis.Version) != rollback {
					t.Fatal("056-B: wrong version after commit or rollback")
				}
				t.Log("AUDIT053 manual restore recovery: bytes retained, intent=0, SQLite SHA and version verified")
			})
		}
	}
}

func TestAudit053WindowsRenameGuardProcessRecovery(t *testing.T) {
	if root := os.Getenv("ST_AUDIT053_RENAME_ROOT"); root != "" {
		f, _ := stage10NativeFolder(t, root)
		must(t, f.FolderConfiguration.CreateMarker())
		indexed := os.Getenv("ST_AUDIT053_RENAME_INDEX") == "true"
		audit053RenameFixture(t, f, indexed)
		scans := make(chan string, 64)
		_, err := f.pullerIteration(t.Context(), scans)
		must(t, err)
		audit053CheckRenameRetained(t, f)
		for _, name := range []string{"old-a", "old-b"} {
			guard, err := f.readRenameGuard(name)
			must(t, err)
			if guard == nil || guard.Target != "new-image" {
				t.Fatal("source protection not durable")
			}
		}
		stage10ExitAt("rename-target-committed")
	}
	for _, indexed := range []string{"true", "false"} {
		t.Run("index="+indexed, func(t *testing.T) {
			root := t.TempDir()
			exe, err := os.Executable()
			must(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit053WindowsRenameGuardProcessRecovery$", "-test.v")
			cmd.Env = append(os.Environ(), "ST_AUDIT053_RENAME_ROOT="+root, "ST_AUDIT053_RENAME_INDEX="+indexed)
			output, err := cmd.CombinedOutput()
			t.Logf("child output:\n%s", output)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
				t.Fatalf("child did not reach target commit: %v", err)
			}
			f, database := stage10NativeFolder(t, root)
			f.BlockIndexing = indexed == "true"
			f.MaxConflicts = 5
			audit053CheckRenameRetained(t, f)
			for _, name := range []string{"old-a", "old-b"} {
				guard, err := f.readRenameGuard(name)
				must(t, err)
				if guard == nil {
					t.Fatal("source protection lost after process restart")
				}
				basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
				must(t, err)
				if !ok || basis.IsDeleted() {
					t.Fatal("protected source index lost before rescan")
				}
				f.ScheduleForceRescan(basis)
			}
			must(t, f.handleForcedRescans(t.Context()))
			scans := make(chan string, 64)
			for i := 0; i < 3; i++ {
				_, err := f.pullerIteration(t.Context(), scans)
				must(t, err)
			}
			audit053CheckRenameRetained(t, f)
			pending, err := f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("source recovery left installation intent")
			}
			t.Log("AUDIT053 multiblock protected sources survived target commit, process restart and rescan")
		})
	}
}

// An observed mismatch is protected even if the destination has a different
// block list, or the remote deletion arrives only after a successful commit.
func TestAudit056WindowsObservedSourceRestart(t *testing.T) {
	if root := os.Getenv("ST_AUDIT056_ROOT"); root != "" {
		f, _ := stage10NativeFolder(t, root)
		must(t, f.FolderConfiguration.CreateMarker())
		m := &testModel{model: f.model, t: t}
		audit056ObservedMismatch(t, m, f, os.Getenv("ST_AUDIT056_ON") == "true", os.Getenv("ST_AUDIT056_LATE") == "true", false, func() {
			stage10ExitAt("observed-source-target-committed")
		})
		t.Fatal("missing target commit exit")
	}
	for _, enabled := range []string{"false", "true"} {
		for _, late := range []string{"false", "true"} {
			t.Run("on="+enabled+"/late="+late, func(t *testing.T) {
				root := t.TempDir()
				exe, err := os.Executable()
				must(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAudit056WindowsObservedSourceRestart$", "-test.v")
				cmd.Env = append(os.Environ(), "ST_AUDIT056_ROOT="+root, "ST_AUDIT056_ON="+enabled, "ST_AUDIT056_LATE="+late)
				output, err := cmd.CombinedOutput()
				t.Logf("child output:\n%s", output)
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
					t.Fatalf("child did not exit after destination commit: %v", err)
				}
				f, database := stage10NativeFolder(t, root)
				f.BlockIndexing = true
				f.MaxConflicts = 5
				if enabled == "true" {
					f.WeakHashMinSizeMiB = 1
				}
				const source, target = "old-image", "new-image"
				guard, err := f.readRenameGuard(source)
				must(t, err)
				if guard == nil || !guard.Observed {
					t.Fatal("observed-source protection did not survive restart")
				}
				if late == "true" {
					deleted := guard.Basis
					deleted.Version = deleted.Version.Copy()
					deleted.SetDeleted(device1.Short())
					deleted.Sequence = 2
					must(t, database.Update(f.folderID, device1, []protocol.FileInfo{deleted}))
				}
				must(t, f.reconcileBeforeMutation(t.Context()))
				must(t, f.handleForcedRescans(t.Context()))
				scans := make(chan string, 64)
				for range 3 {
					_, err := f.pullerIteration(t.Context(), scans)
					must(t, err)
				}
				must(t, f.scanSubdirs(t.Context(), nil))
				var original []byte
				for i := byte(1); i <= 8; i++ {
					original = append(original, bytes.Repeat([]byte{i}, protocol.MinBlockSize)...)
				}
				modified := bytes.Clone(original)
				modified[0] ^= 0xff
				payload := bytes.Clone(original)
				if late == "false" {
					copy(payload[protocol.MinBlockSize:2*protocol.MinBlockSize], bytes.Repeat([]byte{99}, protocol.MinBlockSize))
				}
				must(t, equalContents(f.mtimefs, target, payload))
				retained := false
				hash := sha256.Sum256(modified[:protocol.MinBlockSize])
				for _, name := range append([]string{source}, existingConflicts(source, f.mtimefs)...) {
					if equalContents(f.mtimefs, name, modified) != nil {
						continue
					}
					local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
					must(t, err)
					retained = retained || ok && !local.IsInvalid() && !local.IsDeleted() &&
						len(local.Blocks) == 8 && bytes.Equal(local.Blocks[0].Hash, hash[:])
				}
				if !retained {
					t.Fatal("056-A: no intact and indexed modified source after restart")
				}
				t.Log("AUDIT056 observed-source restart: modified bytes and SQLite SHA retained")
			})
		}
	}
}
