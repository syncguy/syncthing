// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"encoding/base64"
	"errors"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/versioner"
)

func (f *folder) replacementCleanupPrefix() string {
	return "rh-replacement-clean/v1/" + base64.RawURLEncoding.EncodeToString([]byte(f.folderID)) + "/"
}

func (f *folder) recordReplacementCleanup(path string) error {
	key := f.replacementCleanupPrefix() + base64.RawURLEncoding.EncodeToString([]byte(path))
	return f.db.PutKV(key, []byte(path))
}

// Cleanup is independent of the periodic timer. It is replayable, and
// postponed until no installation or manual-restore intent can own an
// archive that the normal retention policy would otherwise remove.
func (f *folder) reconcileReplacementCleanup() error {
	pending, err := f.hasInstallIntents()
	if err != nil || pending {
		return err
	}
	restores, errFn := f.db.PrefixKV(restoreIntentPrefix(f.folderID))
	for range restores {
		pending = true
		break
	}
	if err := errFn(); err != nil || pending {
		return err
	}
	for {
		prefix := f.replacementCleanupPrefix()
		it, errFn := f.db.PrefixKV(prefix)
		key, path := "", ""
		for entry := range it {
			key, path = entry.Key, string(entry.Value)
			break
		}
		if err := errFn(); err != nil {
			return err
		}
		if key == "" {
			return nil
		}
		canonical, err := fs.Canonicalize(path)
		if err != nil || canonical == "." || canonical != path ||
			key != prefix+base64.RawURLEncoding.EncodeToString([]byte(path)) {
			return errors.New("invalid replacement cleanup record")
		}
		if f.versioner == nil {
			// The versioner may have been disabled after the commit.
			// Retain the ticket, but do not block synchronization.
			return nil
		}
		versioner.CleanReplacementVersions(f.versioner, path)
		if err := f.db.DeleteKV(key); err != nil {
			return err
		}
	}
}
