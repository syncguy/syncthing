// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Package osutil implements utilities for native OS support.
package osutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/fs"
)

// RenameOrCopy renames a file, leaving source file intact in case of failure.
// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func RenameOrCopy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string) error {
	resources, release := renameCoordination.acquire(src, dst, from, to)
	defer release()
	if err := validateRenameEndpoints(resources, src, dst, from, to, false); err != nil {
		return err
	}

	return withPreparedTarget(dst, from, to, func() error {
		// Optimisation 1
		if src.Type() == dst.Type() && src.URI() == dst.URI() {
			return src.Rename(from, to)
		}

		// "Optimisation" 2
		// Try to find a common prefix between the two filesystems, use that as the base for the new one
		// and try a rename.
		if src.Type() == fs.FilesystemTypeBasic && dst.Type() == fs.FilesystemTypeBasic {
			commonPrefix := fs.CommonPrefix(src.URI(), dst.URI())
			if len(commonPrefix) > 0 {
				commonFs := fs.NewFilesystem(src.Type(), commonPrefix)
				err := commonFs.Rename(
					filepath.Join(strings.TrimPrefix(src.URI(), commonPrefix), from),
					filepath.Join(strings.TrimPrefix(dst.URI(), commonPrefix), to),
				)
				if err == nil {
					return nil
				}
			}
		}

		// Everything is sad, do a copy and delete.
		if _, err := dst.Lstat(to); err == nil {
			if err := dst.Remove(to); err != nil {
				return err
			}
		} else if !fs.IsNotExist(err) {
			return err
		}

		created, identity, sourceIdentity, err := copyFileContents(method, src, dst, from, to, true, resources.src.file)
		if err != nil {
			if created {
				if cleanupErr := removePartialCopy(dst, to, identity); cleanupErr != nil {
					err = errors.Join(err, cleanupErr)
				}
			}
			return err
		}

		if err := verifyCopyIdentity(src, from, sourceIdentity); err != nil {
			return err
		}
		return withPreparedTarget(src, from, from, func() error {
			if err := verifyCopyIdentity(src, from, sourceIdentity); err != nil {
				return err
			}
			return src.Remove(from)
		})
	})
}

// Copy copies the file content from source to destination.
// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func Copy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string) error {
	resources, release := renameCoordination.acquire(src, dst, from, to)
	defer release()
	if err := validateRenameEndpoints(resources, src, dst, from, to, true); err != nil {
		return err
	}
	return withPreparedTarget(dst, from, to, func() error {
		_, _, _, err := copyFileContents(method, src, dst, from, to, false, resources.src.file)
		return err
	})
}

// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func withPreparedTarget(filesystem fs.Filesystem, from, to string, f func() error) (err error) {
	// Make sure the destination directory is writeable
	toDir := filepath.Dir(to)
	if info, err := filesystem.Stat(toDir); err == nil && info.IsDir() && info.Mode()&0o200 == 0 {
		if err := filesystem.Chmod(toDir, info.Mode()|0o200); err != nil {
			return err
		}
		defer func() {
			if restoreErr := filesystem.Chmod(toDir, info.Mode()); restoreErr != nil {
				err = errors.Join(err, restoreErr)
			}
		}()
	}

	// On Windows, make sure the destination file is writeable (or we can't delete it)
	if build.IsWindows {
		filesystem.Chmod(to, 0o666)
		if !strings.EqualFold(from, to) {
			err := filesystem.Remove(to)
			if err != nil && !fs.IsNotExist(err) {
				return err
			}
		}
	}
	return f()
}

// copyFileContents copies the contents of the file named src to the file named
// by dst. The file will be created if it does not already exist. If the
// destination file exists, all its contents will be replaced by the contents
// of the source file.
func copyFileContents(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, src, dst string, exclusive bool, expectedSource os.FileInfo) (created bool, identity, sourceIdentity fs.FileInfo, err error) {
	in, err := srcFs.Open(src)
	if err != nil {
		return
	}
	defer func() {
		if closeErr := in.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	sourceIdentity, err = in.Stat()
	if err != nil {
		return
	}
	if expectedSource != nil {
		actual, ok := fs.NativeFileInfoFromHandle(sourceIdentity)
		if !ok || !os.SameFile(expectedSource, actual) {
			err = fmt.Errorf("source was replaced before copy: %s", src)
			return
		}
	}
	var out fs.File
	if exclusive {
		out, err = dstFs.OpenFile(dst, fs.OptReadWrite|fs.OptCreate|fs.OptExclusive, 0o666)
	} else {
		out, err = dstFs.Create(dst)
	}
	if err != nil {
		return
	}
	created = true
	defer func() {
		if exclusive {
			var statErr error
			identity, statErr = out.Stat()
			if statErr != nil {
				err = errors.Join(err, statErr)
			}
		}
		if closeErr := out.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	err = fs.CopyRange(method, in, out, 0, 0, sourceIdentity.Size())
	return
}

// Check an identity immediately before removal. Source replacement or an
// unidentifiable destination is an error, not permission to delete by name.
// External processes can still race a name-based check and removal.
func verifyCopyIdentity(filesystem fs.Filesystem, name string, identity fs.FileInfo) error {
	if identity == nil {
		return fmt.Errorf("file identity unavailable: %s", name)
	}
	current, err := filesystem.Lstat(name)
	if err != nil {
		return err
	}
	if !current.IsRegular() || current.Size() != identity.Size() || !current.ModTime().Equal(identity.ModTime()) {
		return fmt.Errorf("file changed during copy: %s", name)
	}
	if expected, ok := fs.NativeFileInfoFromHandle(identity); ok {
		actual, err := openPhysicalIdentity(filesystem, name)
		if err != nil {
			return err
		}
		if !os.SameFile(expected, actual) {
			return fmt.Errorf("file was replaced during copy: %s", name)
		}
	} else if filesystem.Type() != fs.FilesystemTypeFake {
		return fmt.Errorf("file identity mismatch: %s", name)
	}
	return nil
}

// Only clean up a destination created by this attempt, and only while the
// object still matches. This is not an atomic compare-and-unlink against
// external processes.
func removePartialCopy(dst fs.Filesystem, name string, identity fs.FileInfo) error {
	if err := verifyCopyIdentity(dst, name, identity); err != nil {
		if fs.IsNotExist(err) {
			return nil
		}
		return err
	}
	return dst.Remove(name)
}

func IsDeleted(ffs fs.Filesystem, name string) bool {
	if _, err := ffs.Lstat(name); err != nil {
		if fs.IsNotExist(err) || fs.IsErrCaseConflict(err) {
			return true
		}
	}
	switch TraversesSymlink(ffs, filepath.Dir(name)).(type) {
	case *NotADirectoryError, *TraversesSymlinkError:
		return true
	}
	return false
}

func DirSize(location string) int64 {
	entries, err := os.ReadDir(location)
	if err != nil {
		return 0
	}

	var size int64
	for _, entry := range entries {
		fi, err := entry.Info()
		if err != nil {
			continue
		}
		size += fi.Size()
	}

	return size
}
