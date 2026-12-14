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
	"sync"

	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/fs"
)

// Try to keep this entire operation atomic-like. We shouldn't be doing this
// often enough that there is any contention on this lock.
var renameLock sync.Mutex

// RenameOrCopy renames a file, leaving source file intact in case of failure.
// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func RenameOrCopy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string) error {
	return renameOrCopy(method, src, dst, from, to, false)
}

// RenameOrCopyNoReplace refuses occupied destinations under the same
// process-wide rename lock as RenameOrCopy. Cross-filesystem copies use
// exclusive creation. Native rename still requires the ordinary Syncthing
// single-writer assumption (a foreign writer can race the pathname check).
func RenameOrCopyNoReplace(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, beforeCopy ...func(int64) error) error {
	return renameOrCopy(method, src, dst, from, to, true, beforeCopy...)
}

func renameOrCopy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, noReplace bool, beforeCopy ...func(int64) error) error {
	renameLock.Lock()
	defer renameLock.Unlock()

	prepare := withPreparedTarget
	if noReplace {
		if err := requireAbsent(dst, to); err != nil {
			return err
		}
		prepare = func(filesystem fs.Filesystem, _, to string, fn func() error) error {
			return withWritableTargetDir(filesystem, to, fn)
		}
	}
	return prepare(dst, from, to, func() error {
		// Optimisation 1
		if src.Type() == dst.Type() && src.URI() == dst.URI() {
			return src.Rename(from, to)
		}

		// "Optimisation" 2
		// Try to find a common prefix between the two filesystems, use that as the base for the new one
		// and try a rename.
		if src.Type() == dst.Type() {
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
		if noReplace {
			if err := copyFileNoReplace(method, src, dst, from, to, beforeCopy...); err != nil {
				return err
			}
			// Retain the complete archive if removing the source fails.
			return withPreparedTarget(src, from, from, func() error {
				return src.Remove(from)
			})
		}
		if _, err := dst.Stat(to); !fs.IsNotExist(err) {
			err := dst.Remove(to)
			if err != nil {
				return err
			}
		}

		err := copyFileContents(method, src, dst, from, to)
		if err != nil {
			_ = dst.Remove(to)
			return err
		}

		return withPreparedTarget(src, from, from, func() error {
			return src.Remove(from)
		})
	})
}

// CopyNoReplace creates and synchronizes a new destination without replacing
// an existing file. It never removes the source.
func CopyNoReplace(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, beforeCopy ...func(int64) error) error {
	return withWritableTargetDir(dst, to, func() error {
		return copyFileNoReplace(method, src, dst, from, to, beforeCopy...)
	})
}

// CopyNoReplaceRecorded records the identity of the newly created object
// before writing data. On an ordinary error, remove only the same object.
func CopyNoReplaceRecorded(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, created func(fs.FileInfo) error, beforeCopy ...func(int64) error) error {
	return withWritableTargetDir(dst, to, func() error {
		return copyFileNoReplaceRecorded(method, src, dst, from, to, created, beforeCopy...)
	})
}

// Copy copies the file content from source to destination.
// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func Copy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string) error {
	return withPreparedTarget(dst, from, to, func() error {
		return copyFileContents(method, src, dst, from, to)
	})
}

// Tries hard to succeed on various systems by temporarily tweaking directory
// permissions and removing the destination file when necessary.
func withPreparedTarget(filesystem fs.Filesystem, from, to string, f func() error) error {
	return withWritableTargetDir(filesystem, to, func() error {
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
	})
}

func withWritableTargetDir(filesystem fs.Filesystem, to string, f func() error) error {
	toDir := filepath.Dir(to)
	if info, err := filesystem.Stat(toDir); err == nil && info.IsDir() && info.Mode()&0o200 == 0 {
		filesystem.Chmod(toDir, 0o755)
		defer filesystem.Chmod(toDir, info.Mode())
	}
	return f()
}

func requireAbsent(filesystem fs.Filesystem, name string) error {
	if _, err := filesystem.Lstat(name); !fs.IsNotExist(err) {
		if err == nil {
			err = fs.ErrExist
		}
		return fmt.Errorf("destination %s: %w", name, err)
	}
	return nil
}

// Exclusive creation protects pre-existing archives even on the copy
// fallback. Close both handles before permitting removal of the source.
func copyFileNoReplace(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, beforeCopy ...func(int64) error) error {
	return copyFileNoReplaceRecorded(method, src, dst, from, to, nil, beforeCopy...)
}

func copyFileNoReplaceRecorded(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, created func(fs.FileInfo) error, beforeCopy ...func(int64) error) (retErr error) {
	in, err := src.Open(from)
	if err != nil {
		return err
	}
	var out fs.File
	var opened fs.FileInfo
	// Close both handles before deciding whether the copy succeeded.
	// In particular a late source Close failure must not strand a
	// destination that would block retry of an exclusive copy.
	defer func() {
		if out != nil {
			retErr = errors.Join(retErr, out.Close())
		}
		retErr = errors.Join(retErr, in.Close())
		if retErr != nil && opened != nil {
			current, err := dst.Lstat(to)
			if err == nil && dst.SameFile(fs.PhysicalFileInfo(opened), fs.PhysicalFileInfo(current)) {
				retErr = errors.Join(retErr, dst.Remove(to))
			}
		}
	}()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.IsRegular() {
		return errors.New("non-regular archive source")
	}
	// Consult the actual opened source size, not a deleted index entry,
	// immediately before creating a destination on a different filesystem.
	for _, check := range beforeCopy {
		if err := check(info.Size()); err != nil {
			return err
		}
	}
	out, err = dst.OpenFile(to, fs.OptWriteOnly|fs.OptCreate|fs.OptExclusive, info.Mode()&fs.ModePerm)
	if err != nil {
		return err
	}
	// Capture the opened object, not just the name. On an ordinary
	// failure, refuse cleanup if the pathname now identifies another file.
	opened, err = out.Stat()
	if err != nil {
		return err
	}
	if created != nil {
		if err := created(opened); err != nil {
			return err
		}
	}
	if err := fs.CopyRange(method, in, out, 0, 0, info.Size()); err != nil {
		return err
	}
	return out.Sync()
}

// copyFileContents copies the contents of the file named src to the file named
// by dst. The file will be created if it does not already exist. If the
// destination file exists, all its contents will be replaced by the contents
// of the source file.
func copyFileContents(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, src, dst string) (err error) {
	in, err := srcFs.Open(src)
	if err != nil {
		return
	}
	defer in.Close()
	out, err := dstFs.Create(dst)
	if err != nil {
		return
	}
	defer func() {
		cerr := out.Close()
		if err == nil {
			err = cerr
		}
	}()
	inFi, err := in.Stat()
	if err != nil {
		return
	}
	err = fs.CopyRange(method, in, out, 0, 0, inFi.Size())
	return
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
