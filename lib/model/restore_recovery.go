// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/versioner"
)

func restoreIntentPrefix(folder string) string {
	return "rh-restore/v1/" + base64.RawURLEncoding.EncodeToString([]byte(folder)) + "/"
}

func restoreIntentKey(folder, path string) string {
	return restoreIntentPrefix(folder) + base64.RawURLEncoding.EncodeToString([]byte(path))
}

// Invalidate the current indexed generation before clearing a committed
// restore intent. The runner excludes concurrent index-changing operations;
// MustRescan survives a process exit before the scheduled scan runs.
func invalidateRestoredPath(database db.DB, folderID, path string) error {
	basis, ok, err := database.GetDeviceFile(folderID, protocol.LocalDeviceID, path)
	if err != nil || !ok {
		return err
	}
	if basis.IsDeleted() || basis.IsInvalid() || basis.Type != protocol.FileInfoTypeFile {
		return nil
	}
	basis.SetMustRescan()
	return database.Update(folderID, protocol.LocalDeviceID, []protocol.FileInfo{basis})
}

func (f *folder) recoverRestoreIntents(ctx context.Context) error {
	prefix := restoreIntentPrefix(f.folderID)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var entry db.KeyValue
		it, errFn := f.db.PrefixKV(prefix)
		for item := range it {
			entry = item
			break
		}
		if err := errFn(); err != nil {
			return err
		}
		if entry.Key == "" {
			return nil
		}
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(entry.Key, prefix))
		if err != nil {
			return err
		}
		path, err := fs.Canonicalize(string(raw))
		if err != nil || path == "." || path != string(raw) || entry.Key != restoreIntentKey(f.folderID, path) {
			return errors.New("invalid manual restore intent key")
		}
		release, err := f.ioLimiter.AcquireWithContext(ctx, 1)
		if err != nil {
			return err
		}
		err = func() error {
			defer release()
			defer f.lockSourceMutation()()
			if err := versioner.RecoverRestore(ctx, f.versioner, path, entry.Value, func() error {
				return invalidateRestoredPath(f.db, f.folderID, path)
			}); err != nil {
				return err
			}
			return f.db.DeleteKV(entry.Key)
		}()
		if err != nil {
			return fmt.Errorf("reconciling manual restore %q: %w", path, err)
		}
		f.sl.Info("Manual restore reconciled", "file", path)
		f.ScheduleScan()
	}
}
