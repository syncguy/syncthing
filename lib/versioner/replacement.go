// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"errors"
	"fmt"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

// ArchiveForReplacement archives the old file and returns a single-use
// completion callback. Built-in versioners retain the exact archived path
// until installation succeeds. On failure, restore only to an absent name.
// External versioners keep their existing contract: they provide no receipt
// and cannot be rolled back automatically.
func ArchiveForReplacement(v Versioner, path string) (func(bool) error, error) {
	return ArchiveForReplacementAt(v, path, time.Now())
}

// ArchiveForReplacementAt uses the same timestamp as a durable archive plan.
func ArchiveForReplacementAt(v Versioner, path string, now time.Time, deferCleanup ...bool) (func(bool) error, error) {
	retain := len(deferCleanup) != 0 && deferCleanup[0]
	switch v := v.(type) {
	case *versionerWithErrorContext:
		finish, err := ArchiveForReplacementAt(v.Versioner, path, now, deferCleanup...)
		if err != nil || finish == nil {
			return finish, v.wrapError(err, "prepare replacement")
		}
		return func(installed bool) error {
			return v.wrapError(finish(installed), "finish replacement")
		}, nil
	case simple:
		return prepareReplacementArchiveAt(v.copyRangeMethod, v.folderFs, v.versionsFs, path, TagFilename, func() {
			if !retain {
				cleanVersions(v.versionsFs, findAllVersions(v.versionsFs, path), v.toRemove)
			}
		}, now, v.minDiskFree)
	case *staggered:
		return prepareReplacementArchiveAt(v.copyRangeMethod, v.folderFs, v.versionsFs, path, TagFilename, func() {
			if !retain {
				cleanVersions(v.versionsFs, findAllVersions(v.versionsFs, path), v.toRemove)
			}
		}, now, v.minDiskFree)
	case *trashcan:
		return prepareReplacementArchiveAt(v.copyRangeMethod, v.folderFs, v.versionsFs, path, func(name, _ string) string {
			return name
		}, nil, now)
	default:
		if err := v.Archive(path); err != nil {
			return nil, err
		}
		return func(installed bool) error {
			if !installed {
				return errors.New("versioner does not support automatic rollback; inspect archived file")
			}
			return nil
		}, nil
	}
}

// CleanReplacementVersions applies the normal per-file retention policy
// after the model has released every installation/restore dependency.
func CleanReplacementVersions(v Versioner, path string) {
	switch v := v.(type) {
	case *versionerWithErrorContext:
		CleanReplacementVersions(v.Versioner, path)
	case simple:
		cleanVersions(v.versionsFs, findAllVersions(v.versionsFs, path), v.toRemove)
	case *staggered:
		cleanVersions(v.versionsFs, findAllVersions(v.versionsFs, path), v.toRemove)
	}
}

// ReplacementArchiveLocation identifies the exact archive before any move.
// External versioners do not expose such a location.
func ReplacementArchiveLocation(v Versioner, path string, now time.Time) (fs.Filesystem, string, error) {
	path = osutil.NativeFilename(path)
	switch v := v.(type) {
	case *versionerWithErrorContext:
		return ReplacementArchiveLocation(v.Versioner, path, now)
	case simple:
		return v.versionsFs, TagFilename(path, now.Format(TimeFormat)), nil
	case *staggered:
		return v.versionsFs, TagFilename(path, now.Format(TimeFormat)), nil
	case *trashcan:
		return v.versionsFs, path, nil
	default:
		return nil, "", errors.New("versioner does not expose a durable replacement archive")
	}
}

func prepareReplacementArchive(method fs.CopyRangeMethod, src, dst fs.Filesystem, path string, tagger fileTagger, cleanup func(), reserve ...config.Size) (func(bool) error, error) {
	return prepareReplacementArchiveAt(method, src, dst, path, tagger, cleanup, time.Now(), reserve...)
}

func prepareReplacementArchiveAt(method fs.CopyRangeMethod, src, dst fs.Filesystem, path string, tagger fileTagger, cleanup func(), now time.Time, reserve ...config.Size) (func(bool) error, error) {
	path = osutil.NativeFilename(path)
	original, err := src.Lstat(path)
	if err != nil {
		return nil, err
	}
	archived, err := archiveFileWithPathAt(method, src, dst, path, tagger, now, reserve...)
	if err != nil {
		return nil, err
	}
	if archived == "" {
		return nil, errors.New("original disappeared before archiving")
	}
	snapshot, err := dst.Lstat(archived)
	if err != nil {
		return nil, fmt.Errorf("checking archived file %s: %w", archived, err)
	}
	if !snapshot.IsRegular() || snapshot.Size() != original.Size() {
		return nil, fmt.Errorf("unexpected archived file geometry: %s", archived)
	}
	return func(installed bool) error {
		if installed {
			if cleanup != nil {
				cleanup()
			}
			return nil
		}
		if _, err := src.Lstat(path); !fs.IsNotExist(err) {
			return fmt.Errorf("rollback refused: destination not confirmed absent; old file retained at %s", archived)
		}
		current, err := dst.Lstat(archived)
		if err != nil {
			return err
		}
		if !current.IsRegular() || !dst.SameFile(fs.PhysicalFileInfo(snapshot), fs.PhysicalFileInfo(current)) ||
			current.Size() != snapshot.Size() || !current.ModTime().Equal(snapshot.ModTime()) {
			return fmt.Errorf("rollback refused: archive changed: %s", archived)
		}
		// Restore from the exact archive. This is best effort; another
		// process can still race the path check and the move.
		if err := osutil.RenameOrCopyNoReplace(method, dst, src, archived, path, archiveCopySpaceCheck(src, path, reserve...)); err != nil {
			return fmt.Errorf("restoring archive %s: %w", archived, err)
		}
		return src.Chtimes(path, original.ModTime(), original.ModTime())
	}, nil
}
