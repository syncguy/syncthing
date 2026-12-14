// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"crypto/sha256"
	"testing"

	"github.com/syncthing/syncthing/internal/db/sqlite"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

func TestInstallRecoverySQLiteRestart(t *testing.T) {
	for _, mode := range []string{"before-commit", "after-commit", "rollback", "missing", "third-content"} {
		t.Run(mode, func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			f.IgnorePerms = true
			dbPath := t.TempDir()
			database, err := sqlite.Open(dbPath)
			must(t, err)
			f.db = database
			oldData, newData := []byte("old!"), []byte("new!")
			const name = "image"
			writeFile(t, f.mtimefs, name, oldData)
			info, err := f.mtimefs.Lstat(name)
			must(t, err)
			basis, err := scanner.CreateFileInfo(info, name, f.mtimefs, false, false, f.XattrFilter)
			must(t, err)
			oldHash := sha256.Sum256(oldData)
			basis.RawBlockSize = protocol.MinBlockSize
			basis.Blocks = []protocol.BlockInfo{{Size: len(oldData), Hash: oldHash[:]}}
			basis.Version = protocol.Vector{}.Update(myID.Short())
			must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis}))
			basis, _, err = database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			target := basis
			target.Version = protocol.Vector{}.Update(device1.Short())
			target.Sequence = 0
			newHash := sha256.Sum256(newData)
			target.Blocks = []protocol.BlockInfo{{Size: len(newData), Hash: newHash[:]}}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			key, err := f.recordInstallIntent(target, basis, true, fs.TempName(name))
			must(t, err)
			switch mode {
			case "missing":
				must(t, f.mtimefs.Remove(name))
			case "rollback":
				// Old image intact.
			default:
				data := newData
				if mode == "third-content" {
					data = []byte("else")
				}
				writeFile(t, f.mtimefs, name, data)
				must(t, f.mtimefs.Chtimes(name, basis.ModTime(), basis.ModTime()))
			}
			if mode == "after-commit" {
				must(t, database.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{target}))
			}
			seq, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			must(t, database.Close())
			database, err = sqlite.Open(dbPath)
			must(t, err)
			defer database.Close()
			f.db = database
			err = f.recoverInstallIntents(t.Context())
			ambiguous := mode == "missing" || mode == "third-content"
			if (err != nil) != ambiguous {
				t.Fatalf("recovery error=%v, ambiguous=%t", err, ambiguous)
			}
			local, ok, err := database.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
			must(t, err)
			if !ok || local.IsDeleted() {
				t.Fatal("local file disappeared or became tombstone")
			}
			want := target
			if ambiguous || mode == "rollback" {
				want = basis
			}
			if !sameInstallGeneration(local, want) {
				t.Fatalf("wrong recovered generation: %v", local)
			}
			after, err := database.GetDeviceSequence(f.folderID, protocol.LocalDeviceID)
			must(t, err)
			if mode != "before-commit" && after != seq {
				t.Fatal("recovery wrote an unnecessary index version")
			}
			it, errFn := database.PrefixKV(key)
			count := 0
			for range it {
				count++
			}
			must(t, errFn())
			if (count != 0) != ambiguous {
				t.Fatal("incorrect durable intent retention")
			}
		})
	}
}
