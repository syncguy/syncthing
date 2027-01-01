// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/rand"
)

func TestSharingRetryCanonicalProtection(t *testing.T) {
	var batch scanBatch
	batch.protectDeletionPath(filepath.Join("e\u0301", "data"))
	batch.protectDeletionPath(".")
	for _, path := range []string{
		filepath.Join("é", "data"),
		filepath.Join("é", "data", "old.tib"),
		filepath.Join("e\u0301", "data", "old.tib"),
	} {
		if !batch.deletionProtected(path) {
			t.Errorf("canonical path not protected: %q", path)
		}
	}
	for _, path := range []string{
		".", "unrelated.tib", "é", filepath.Join("é", "datastore"),
	} {
		if batch.deletionProtected(path) {
			t.Errorf("protection escaped its indexed prefix: %q", path)
		}
	}
}

func TestSharingRetryNormalizationAliasLookup(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32))
	for _, test := range []struct {
		raw       string
		canonical string
	}{
		{"e\u0301.tib", "é.tib"},
		// Do not rely on NFC != NFD: even ASCII can have a canonical
		// singleton equivalent (Kelvin sign → K).
		{"\u212a.tib", "K.tib"},
	} {
		writeFile(t, ffs, test.raw, []byte("payload"))
		d := inspectNormalizationAlias(ffs, test.canonical)
		if d.prefix != test.canonical || d.raw != test.raw || d.err != nil {
			t.Fatalf("alias evidence %q: %+v", test.canonical, d)
		}
		must(t, ffs.Remove(test.raw))
		if d := inspectNormalizationAlias(ffs, test.canonical); d.prefix != "" {
			t.Fatalf("genuine deletion prevented: %+v", d)
		}
	}

	must(t, ffs.Mkdir("e\u0301", 0o755))
	writeFile(t, ffs, filepath.Join("e\u0301", "child.tib"), []byte("payload"))
	d := inspectNormalizationAlias(ffs, filepath.Join("é", "child.tib"))
	if d.prefix != "é" || d.raw != "e\u0301" || d.err != nil {
		t.Fatalf("first missing canonical ancestor not protected: %+v", d)
	}
	if d := inspectNormalizationAlias(ffs, filepath.Join("absent", "child.tib")); d.prefix != "" {
		t.Fatalf("genuine missing ancestor prevented: %+v", d)
	}
}

type unavailableNormalizationListing struct {
	fs.Filesystem
}

func (f unavailableNormalizationListing) DirNames(string) ([]string, error) {
	return nil, errors.New("directory listing unavailable")
}

func TestSharingRetryNormalizationAliasUncertainParent(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeFake, rand.String(32))
	d := inspectNormalizationAlias(unavailableNormalizationListing{ffs}, "é.tib")
	if d.prefix != "é.tib" || d.err == nil {
		t.Fatalf("uncertain listing did not defer the candidate: %+v", d)
	}
}

// Exercise the actual findRename entry point with no scanner error having
// arrived yet, as can happen when hashers stream results concurrently with
// the filesystem walker. The physical sharing-violation scan/retry tests are
// separate. This also checks an ordinary true deletion remains eligible.
func TestSharingRetryFindRenameBeforeScanError(t *testing.T) {
	if !build.IsWindows {
		t.Skip("Windows normalization-deletion guard")
	}
	cfg := newFolderConfig()
	cfg.FilesystemType = config.FilesystemTypeBasic
	cfg.Path = t.TempDir()
	cfg.AutoNormalize = true
	f, db := setupDeletionCheck(t, cfg)
	old := genFiles(1)[0]
	old.Name = "é.tib"
	old.Size = int64(old.Blocks[0].Size)
	old.BlocksHash = protocol.BlocksHash(old.Blocks)
	must(t, db.Update(f.ID, protocol.LocalDeviceID, []protocol.FileInfo{old}))
	raw := "e\u0301.tib"
	writeFile(t, f.fs, raw, []byte("payload"))
	if !osutil.IsDeleted(f.fs, old.Name) {
		t.Fatal("test requires distinct raw and canonical spellings")
	}
	clone := old
	clone.Name = "clone.tib"
	batch := f.newScanBatch()
	if _, found := f.findRename(t.Context(), clone, batch); found || !batch.deletionProtected(old.Name) {
		t.Fatal("findRename would delete an indexed canonical alias before scanner reports it")
	}
	if len(f.sharingRetries.entries) != 0 {
		t.Fatal("unlocked, unrelated alias should not start sharing retry")
	}
	must(t, f.fs.Remove(raw))
	if _, found := f.findRename(t.Context(), clone, f.newScanBatch()); !found {
		t.Fatal("real deletion should still be eligible for rename detection")
	}
}
