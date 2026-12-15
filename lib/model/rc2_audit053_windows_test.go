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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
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
	previous, current := []byte("previous generation"), []byte("current generation")
	if root := os.Getenv("ST_AUDIT053_RESTORE_ROOT"); root != "" {
		kind, at := os.Getenv("ST_AUDIT053_RESTORE_KIND"), os.Getenv("ST_AUDIT053_RESTORE_AT")
		f, database := stage10NativeFolder(t, root)
		v := audit053Versioner(t, f, kind)
		writeFile(t, f.mtimefs, name, previous)
		must(t, v.Archive(name))
		if kind == "trashcan" {
			old := time.Unix(1700000000, 0)
			must(t, os.Chtimes(filepath.Join(root, "files", ".stversions", name), old, old))
		}
		versions, err := v.GetVersions()
		must(t, err)
		if len(versions[name]) != 1 {
			t.Fatal("missing archived version")
		}
		writeFile(t, f.mtimefs, name, current)
		key := restoreIntentKey(f.folderID, name)
		saves := 0
		_, err = versioner.RestoreWithJournal(t.Context(), v, name, versions[name][0].VersionTime,
			func(data []byte) error {
				if err := database.PutKV(key, data); err != nil {
					return err
				}
				saves++
				if at == "prepared" && saves == 1 || at == "backup" && saves == 2 {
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
		for _, mode := range []string{"prepared", "backup", "committed", "ambiguous"} {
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
				must(t, f.reconcileBeforeMutation(t.Context()))
				want, archived := previous, current
				if mode == "prepared" {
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
				t.Log("AUDIT053 manual restore recovery: bytes retained, intent=0")
			})
		}
	}
}
