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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/versioner"
)

const audit060Name = "image"

func audit060Simple(cfg config.FolderConfiguration) config.FolderConfiguration {
	cfg.Versioning.Type = "simple"
	cfg.Versioning.Params = map[string]string{"keep": "1", "cleanoutDays": "0"}
	cfg.Versioning.CleanupIntervalS = 0
	return cfg
}

func audit060Archive(t *testing.T, v versioner.Versioner, at time.Time, data []byte) string {
	t.Helper()
	archive, name, err := versioner.ReplacementArchiveLocation(v, audit060Name, at)
	must(t, err)
	must(t, archive.MkdirAll(".", 0o700))
	writeFile(t, archive, name, data)
	return name
}

func audit060KV(t *testing.T, database db.DB, prefix string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	it, errFn := database.PrefixKV(prefix)
	for entry := range it {
		out[entry.Key] = string(entry.Value)
	}
	must(t, errFn())
	return out
}

func audit060Archives(t *testing.T, root string) map[string][sha256.Size]byte {
	t.Helper()
	dir := filepath.Join(root, "files", ".stversions")
	entries, err := os.ReadDir(dir)
	must(t, err)
	out := make(map[string][sha256.Size]byte)
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatal("unexpected archive directory")
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		must(t, err)
		out[entry.Name()] = sha256.Sum256(data)
	}
	return out
}

func audit060Snapshot(t *testing.T, f *sendReceiveFolder, root, mode string) []byte {
	t.Helper()
	archives := audit060Archives(t, root)
	if len(archives) != 2 {
		t.Fatalf("expected exactly two archive generations: %v", archives)
	}
	older, newer := "", ""
	for name := range archives {
		if older == "" || name < older {
			older = name
		}
		if name > newer {
			newer = name
		}
	}
	if archives[older] != sha256.Sum256([]byte("old!")) || archives[newer] != sha256.Sum256([]byte("keep")) {
		t.Fatal("archive ordering or original SHA mismatch")
	}
	installs := audit060KV(t, f.db, f.installIntentPrefix())
	restores := audit060KV(t, f.db, restoreIntentPrefix(f.folderID))
	tickets := audit060KV(t, f.db, f.replacementCleanupPrefix())
	if len(tickets) != 1 {
		t.Fatal("missing durable cleanup ticket")
	}
	for _, value := range tickets {
		if value != audit060Name {
			t.Fatal("unexpected cleanup path")
		}
	}
	switch mode {
	case "install":
		if len(installs) != 1 || len(restores) != 0 {
			t.Fatal("wrong pending installation fixture")
		}
		var intent installIntent
		must(t, json.Unmarshal([]byte(installs[f.installIntentKey(audit060Name)]), &intent))
		if intent.Preserved == nil || intent.Preserved.ArchiveID == "" || intent.Preserved.Path != older {
			t.Fatal("installation does not depend on archive selected for deletion")
		}
	case "restore":
		if len(restores) != 1 || len(installs) != 0 {
			t.Fatal("wrong pending restore fixture")
		}
		var record struct {
			Selected string
			Prepared json.RawMessage
		}
		must(t, json.Unmarshal([]byte(restores[restoreIntentKey(f.folderID, audit060Name)]), &record))
		if record.Selected != older || len(record.Prepared) == 0 || string(record.Prepared) == "null" {
			t.Fatal("restore does not depend on archive selected for deletion")
		}
	case "control":
		if len(installs) != 0 || len(restores) != 0 {
			t.Fatal("unexpected dependency in control")
		}
	default:
		t.Fatal("unknown fixture mode")
	}
	out, err := json.Marshal([]any{archives, installs, restores, tickets})
	must(t, err)
	return out
}

func audit060ProtectedCleanup(t *testing.T, f *sendReceiveFolder, root, mode string) []byte {
	t.Helper()
	before := audit060Snapshot(t, f, root, mode)
	// The exact deferred-cleanup handler used after pull, not the
	// periodic versioner timer and not a test substitute.
	must(t, f.reconcileReplacementCleanup())
	after := audit060Snapshot(t, f, root, mode)
	if !bytes.Equal(before, after) {
		t.Fatal("deferred cleanup changed archives, journal or ticket while protected")
	}
	t.Logf("AUDIT060 deferred cleanup protected %s: two SHA, journal and ticket unchanged", mode)
	return after
}

func audit060Cleaned(t *testing.T, f *sendReceiveFolder, root string) {
	t.Helper()
	archives := audit060Archives(t, root)
	if len(archives) != 1 {
		t.Fatalf("keep=1 did not remove the older archive: %v", archives)
	}
	for _, hash := range archives {
		if hash != sha256.Sum256([]byte("keep")) {
			t.Fatal("wrong retained archive SHA")
		}
	}
	if len(audit060KV(t, f.db, f.replacementCleanupPrefix())) != 0 ||
		len(audit060KV(t, f.db, f.installIntentPrefix())) != 0 ||
		len(audit060KV(t, f.db, restoreIntentPrefix(f.folderID))) != 0 {
		t.Fatal("journal or cleanup ticket retained")
	}
}

type audit060BeforeInstallFS struct {
	fs.Filesystem
	before func()
}

func (f *audit060BeforeInstallFS) Rename(from, to string) error {
	if from == fs.TempName(audit060Name) && to == audit060Name {
		if _, err := f.Filesystem.Lstat(to); fs.IsNotExist(err) {
			f.before()
		}
	}
	return f.Filesystem.Rename(from, to)
}

func audit060RunChild(t *testing.T, test, root, mode string) {
	t.Helper()
	exe, err := os.Executable()
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+test+"$", "-test.v")
	cmd.Env = append(os.Environ(), "ST_AUDIT060_ROOT="+root, "ST_AUDIT060_MODE="+mode)
	output, err := cmd.CombinedOutput()
	t.Logf("child output:\n%s", output)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != stage10Exit {
		t.Fatalf("child did not reach %s: %v", mode, err)
	}
}

func TestAudit060WindowsDeferredCleanup(t *testing.T) {
	if root := os.Getenv("ST_AUDIT060_ROOT"); root != "" {
		mode := os.Getenv("ST_AUDIT060_MODE")
		f, database := stage10NativeFolder(t, root)
		f.FolderConfiguration = audit060Simple(f.FolderConfiguration)
		v, err := versioner.New(f.FolderConfiguration)
		must(t, err)
		f.versioner = v
		must(t, f.FolderConfiguration.CreateMarker())
		// Deliberately newer than the actual installation archive, so
		// keep=1 would remove precisely the archive the intent needs.
		audit060Archive(t, v, time.Now().Add(24*time.Hour), []byte("keep"))
		checkAndExit := func() {
			snapshot := audit060ProtectedCleanup(t, f, root, mode)
			must(t, os.WriteFile(filepath.Join(root, "protected.json"), snapshot, 0o600))
			stage10ExitAt("deferred-cleanup-" + mode)
		}
		if mode == "restore" {
			oldAt := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
			audit060Archive(t, v, oldAt, []byte("old!"))
			writeFile(t, f.mtimefs, audit060Name, []byte("live"))
			must(t, f.recordReplacementCleanup(audit060Name))
			saves := 0
			key := restoreIntentKey(f.folderID, audit060Name)
			_, err := versioner.RestoreWithJournal(t.Context(), v, audit060Name, oldAt,
				func(data []byte) error {
					if err := database.PutKV(key, data); err != nil {
						return err
					}
					saves++
					if saves == 2 {
						checkAndExit() // prepared copy, before moving the working object
					}
					return nil
				}, func() error { return database.DeleteKV(key) })
			must(t, err)
		} else if mode == "install" {
			writeFile(t, f.mtimefs, audit060Name, []byte("old!"))
			must(t, f.scanSubdirs(t.Context(), nil))
			must(t, f.recordReplacementCleanup(audit060Name))
			basis, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, audit060Name)
			must(t, err)
			if !ok || len(basis.Blocks) != 1 {
				t.Fatal("missing indexed installation basis")
			}
			temp := fs.TempName(audit060Name)
			writeFile(t, f.mtimefs, temp, []byte("new!"))
			info, err := f.mtimefs.Lstat(temp)
			must(t, err)
			target := basis
			target.Version = basis.Version.Copy().Update(device1.Short())
			target.Sequence = 0
			target.ModifiedS -= 3600
			hash := sha256.Sum256([]byte("new!"))
			target.Blocks = []protocol.BlockInfo{{Size: 4, Hash: hash[:]}}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			f.mtimefs = &audit060BeforeInstallFS{Filesystem: f.mtimefs, before: checkAndExit}
			must(t, f.performFinishWithReceipt(target, basis, true, temp, make(chan dbUpdateJob, 1),
				make(chan string, 8), &fileIndexReceipt{attemptID: 1}, nil, info))
		}
		t.Fatal("requested cleanup boundary not reached")
	}
	for _, mode := range []string{"install", "restore", "control"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			if mode != "control" {
				audit060RunChild(t, "TestAudit060WindowsDeferredCleanup", root, mode)
			}
			f, _ := stage10NativeFolder(t, root)
			f.FolderConfiguration = audit060Simple(f.FolderConfiguration)
			v, err := versioner.New(f.FolderConfiguration)
			must(t, err)
			f.versioner = v
			if mode == "control" {
				audit060Archive(t, v, time.Now().Add(-24*time.Hour), []byte("old!"))
				audit060Archive(t, v, time.Now().Add(24*time.Hour), []byte("keep"))
				must(t, f.recordReplacementCleanup(audit060Name))
				audit060Snapshot(t, f, root, mode)
				must(t, f.reconcileReplacementCleanup())
				audit060Cleaned(t, f, root)
				t.Log("AUDIT060 unprotected control: older SHA deleted, correct keep=1 survivor")
				return
			}
			before, err := os.ReadFile(filepath.Join(root, "protected.json"))
			must(t, err)
			if !bytes.Equal(before, audit060ProtectedCleanup(t, f, root, mode)) {
				t.Fatal("reopening SQLite changed protected archive state")
			}
			// Resolve the genuine persisted operation by the production
			// recovery path. No deletion of journal or ticket by the test.
			must(t, f.reconcileBeforeMutation(t.Context()))
			audit060Cleaned(t, f, root)
			if mode == "install" {
				must(t, equalContents(f.mtimefs, audit060Name, []byte("new!")))
			} else {
				must(t, equalContents(f.mtimefs, audit060Name, []byte("live")))
			}
			t.Logf("AUDIT060 %s: protected after reopen, normal resolution and correct retention PASS", mode)
		})
	}
}

type audit060RestoreDB struct {
	db.DB
	key, folder, at string
	original        protocol.Vector
	newGenerations  atomic.Int32
}

func (d *audit060RestoreDB) DeleteKV(key string) error {
	if key != d.key || d.at == "" {
		return d.DB.DeleteKV(key)
	}
	fi, ok, err := d.DB.GetDeviceFile(d.folder, protocol.LocalDeviceID, audit060Name)
	if err != nil || !ok || !fi.MustRescan() || !fi.Version.Equal(d.original) {
		return fmt.Errorf("060: MustRescan not durable before DeleteKV: found=%t err=%v", ok, err)
	}
	if d.at == "before-delete" {
		stage10ExitAt("restore-before-delete")
	}
	if err := d.DB.DeleteKV(key); err != nil {
		return err
	}
	stage10ExitAt("restore-after-delete")
	return errors.New("unreachable restore exit")
}

func (d *audit060RestoreDB) Update(folder string, device protocol.DeviceID, files []protocol.FileInfo, opts ...db.UpdateOption) error {
	if err := d.DB.Update(folder, device, files, opts...); err != nil {
		return err
	}
	if folder == d.folder && device == protocol.LocalDeviceID {
		for _, fi := range files {
			if fi.Name == audit060Name && !fi.MustRescan() && !fi.IsInvalid() && !fi.Version.Equal(d.original) {
				d.newGenerations.Add(1)
			}
		}
	}
	return nil
}

func audit060Config(root string) config.FolderConfiguration {
	cfg := audit060Simple(newFolderConfig())
	cfg.FilesystemType = config.FilesystemTypeBasic
	cfg.Path = filepath.Join(root, "files")
	cfg.FSWatcherEnabled = false
	cfg.RescanIntervalS = 0
	cfg.WeakHashMinSizeMiB = 0
	return cfg
}

func audit060StartModel(t *testing.T, cfg config.FolderConfiguration, database db.DB) (*model, func()) {
	t.Helper()
	raw := defaultCfgWrapper.RawCopy()
	raw.SetFolder(cfg)
	w, cancelConfig := newConfigWrapper(raw)
	ev := events.NewLogger()
	ctx, cancel := context.WithCancel(t.Context())
	go ev.Serve(ctx)
	m := NewModel(w, myID, database, nil, ev, protocol.NewKeyGenerator()).(*model)
	done := make(chan struct{})
	go func() {
		m.Serve(ctx)
		close(done)
	}()
	select {
	case <-m.started:
	case <-time.After(15 * time.Second):
		t.Fatal("model startup timed out")
	}
	m.mut.RLock()
	runner, ok := m.folderRunners.Get(cfg.ID)
	m.mut.RUnlock()
	if !ok {
		t.Fatal("model did not start native folder")
	}
	f := runner.(*sendReceiveFolder)
	select {
	case <-f.initialScanFinished:
	case <-time.After(15 * time.Second):
		t.Fatal("initial scan timed out")
	}
	return m, func() {
		cancel()
		<-done
		cancelConfig()
	}
}

func audit060Indexed(t *testing.T, database db.DB, folder string) protocol.FileInfo {
	t.Helper()
	fi, ok, err := database.GetDeviceFile(folder, protocol.LocalDeviceID, audit060Name)
	must(t, err)
	if !ok || fi.IsDeleted() {
		t.Fatal("missing indexed image")
	}
	return fi
}

func audit060CheckRestored(t *testing.T, fi protocol.FileInfo, original protocol.FileInfo) {
	t.Helper()
	hash := sha256.Sum256([]byte("old!"))
	if fi.IsInvalid() || fi.MustRescan() || len(fi.Blocks) != 1 ||
		!bytes.Equal(fi.Blocks[0].Hash, hash[:]) || fi.Version.Compare(original.Version) != protocol.Greater ||
		fi.Size != original.Size || !fi.ModTime().Equal(original.ModTime()) || fi.Permissions != original.Permissions {
		t.Fatalf("wrong restored generation or metadata: %v", fi)
	}
}

func TestAudit060WindowsRestoreJournalClear(t *testing.T) {
	if root := os.Getenv("ST_AUDIT060_ROOT"); root != "" {
		cfg := audit060Config(root)
		must(t, os.MkdirAll(cfg.Path, 0o700))
		must(t, cfg.CreateMarker())
		v, err := versioner.New(cfg)
		must(t, err)
		at := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
		name := audit060Archive(t, v, at, []byte("old!"))
		archive := filepath.Join(cfg.Path, ".stversions", name)
		working := filepath.Join(cfg.Path, audit060Name)
		must(t, os.WriteFile(working, []byte("live"), 0o600))
		must(t, os.Chmod(archive, 0o600))
		mtime := time.Unix(1700000000, 0)
		must(t, os.Chtimes(archive, mtime, mtime))
		must(t, os.Chtimes(working, mtime, mtime))
		ai, err := os.Stat(archive)
		must(t, err)
		wi, err := os.Stat(working)
		must(t, err)
		if ai.Size() != wi.Size() || ai.Mode().Perm() != wi.Mode().Perm() || !ai.ModTime().Equal(wi.ModTime()) {
			t.Fatal("fixture must have equal metadata")
		}
		dbPath := filepath.Join(root, "db")
		must(t, os.MkdirAll(dbPath, 0o700))
		database, err := sqlite.Open(dbPath)
		must(t, err)
		wrapped := &audit060RestoreDB{DB: database, folder: cfg.ID, key: restoreIntentKey(cfg.ID, audit060Name)}
		m, stop := audit060StartModel(t, cfg, wrapped)
		defer stop()
		original := audit060Indexed(t, database, cfg.ID)
		hash := sha256.Sum256([]byte("live"))
		if len(original.Blocks) != 1 || !bytes.Equal(original.Blocks[0].Hash, hash[:]) || original.MustRescan() {
			t.Fatal("initial working generation not indexed")
		}
		saved, err := json.Marshal(original)
		must(t, err)
		must(t, os.WriteFile(filepath.Join(root, "original.json"), saved, 0o600))
		// Arm the exact key only after the initial scan is complete.
		wrapped.original = original.Version
		wrapped.at = os.Getenv("ST_AUDIT060_MODE")
		perFile, err := m.RestoreFolderVersions(cfg.ID, map[string]time.Time{audit060Name: at})
		must(t, err)
		t.Fatalf("live restore did not reach DeleteKV: %v", perFile)
	}
	for _, at := range []string{"before-delete", "after-delete"} {
		t.Run(at, func(t *testing.T) {
			root := t.TempDir()
			audit060RunChild(t, "TestAudit060WindowsRestoreJournalClear", root, at)
			cfg := audit060Config(root)
			dbPath := filepath.Join(root, "db")
			saved, err := os.ReadFile(filepath.Join(root, "original.json"))
			must(t, err)
			var original protocol.FileInfo
			must(t, json.Unmarshal(saved, &original))
			database, err := sqlite.Open(dbPath)
			must(t, err)
			// Read the durable state BEFORE constructing or starting the model.
			invalid := audit060Indexed(t, database, cfg.ID)
			journal := audit060KV(t, database, restoreIntentPrefix(cfg.ID))
			_, present := journal[restoreIntentKey(cfg.ID, audit060Name)]
			if !invalid.MustRescan() || !invalid.Version.Equal(original.Version) ||
				present != (at == "before-delete") || len(journal) > 1 {
				t.Fatal("wrong pre-scan durable flag/journal state")
			}
			must(t, equalContents(cfg.Filesystem(), audit060Name, []byte("old!")))
			t.Logf("AUDIT060 %s pre-scan: MustRescan=true journal=%t original version retained", at, present)
			wrapped := &audit060RestoreDB{DB: database, folder: cfg.ID, original: original.Version}
			_, stop := audit060StartModel(t, cfg, wrapped)
			// No ScanFolder, ScheduleScan or manual flag setting by the test.
			restored := audit060Indexed(t, database, cfg.ID)
			audit060CheckRestored(t, restored, original)
			stop()
			if wrapped.newGenerations.Load() != 1 || len(audit060KV(t, database, restoreIntentPrefix(cfg.ID))) != 0 {
				t.Fatal("startup did not publish exactly one new generation and clear journal")
			}
			must(t, database.Close())
			database, err = sqlite.Open(dbPath)
			must(t, err)
			second := &audit060RestoreDB{DB: database, folder: cfg.ID, original: restored.Version}
			_, stop = audit060StartModel(t, cfg, second)
			again := audit060Indexed(t, database, cfg.ID)
			audit060CheckRestored(t, again, original)
			stop()
			if second.newGenerations.Load() != 0 || !again.Version.Equal(restored.Version) ||
				again.Sequence != restored.Sequence || len(audit060KV(t, database, restoreIntentPrefix(cfg.ID))) != 0 {
				t.Fatal("second startup published another generation or left recovery state")
			}
			must(t, equalContents(cfg.Filesystem(), audit060Name, []byte("old!")))
			must(t, database.Close())
			t.Logf("AUDIT060 %s: startup SHA, one generation, journal/flag cleared, second startup unchanged PASS", at)
		})
	}
}
