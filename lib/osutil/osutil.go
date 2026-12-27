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
	"log/slog"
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
	return renameOrCopy(method, src, dst, from, to, false)
}

// RenameOrCopyNoReplace refuses occupied destinations under the same
// resource lease as RenameOrCopy. Cross-filesystem copies use
// exclusive creation. Native rename still requires the ordinary Syncthing
// single-writer assumption (a foreign writer can race the pathname check).
func RenameOrCopyNoReplace(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, beforeCopy ...func(int64) error) error {
	return renameOrCopy(method, src, dst, from, to, true, beforeCopy...)
}

func renameOrCopy(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, noReplace bool, beforeCopy ...func(int64) error) error {
	resources, release := renameCoordination.acquire(src, dst, from, to)
	defer release()

	prepare := func(filesystem fs.Filesystem, from, to string, fn func() error) error {
		return withPreparedTarget(filesystem, from, to, fn)
	}
	if noReplace {
		if err := requireAbsent(dst, to); err != nil {
			return err
		}
		prepare = func(filesystem fs.Filesystem, _, to string, fn func() error) error {
			return withWritableTargetDir(filesystem, to, fn)
		}
	}
	if err := validateRenameEndpoints(resources, src, dst, from, to, false); err != nil {
		return err
	}
	return prepare(dst, from, to, func() error {
		// The directory preparation may have taken time. Compare the
		// identities that must still be present before a native move.
		for _, item := range []struct {
			filesystem fs.Filesystem
			name       string
			expected   os.FileInfo
		}{
			{src, filepath.Dir(from), resources.src.parent},
			{dst, filepath.Dir(to), resources.dst.parent},
			{src, from, resources.src.file},
		} {
			if item.expected == nil {
				continue
			}
			actual, err := openPhysicalIdentity(item.filesystem, item.name)
			if err != nil {
				return err
			}
			if !os.SameFile(item.expected, actual) {
				return fmt.Errorf("rename identity changed after preparation: %s", item.name)
			}
		}
		if noReplace {
			if err := requireAbsent(dst, to); err != nil {
				return err
			}
		}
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
				srcDir, srcErr := filepath.Rel(commonPrefix, src.URI())
				dstDir, dstErr := filepath.Rel(commonPrefix, dst.URI())
				if srcErr == nil && dstErr == nil {
					commonFs := fs.NewFilesystem(src.Type(), commonPrefix)
					commonFrom, commonTo := filepath.Join(srcDir, from), filepath.Join(dstDir, to)
					// A wider common root must resolve the same resources as
					// the leased endpoints, or we must not rename through it.
					// An unavailable probe may use the original copy path;
					// an observed identity mismatch is a hard failure.
					usable := true
					for _, item := range []struct {
						name     string
						expected os.FileInfo
					}{
						{filepath.Dir(commonFrom), resources.src.parent},
						{filepath.Dir(commonTo), resources.dst.parent},
						{commonFrom, resources.src.file},
					} {
						if item.expected == nil {
							usable = false
							continue
						}
						actual, err := openPhysicalIdentity(commonFs, item.name)
						if err != nil {
							usable = false
							continue
						}
						if !os.SameFile(item.expected, actual) {
							return fmt.Errorf("common-root rename identity changed: %s", item.name)
						}
					}
					if usable {
						if noReplace {
							if err := requireAbsent(commonFs, commonTo); err != nil {
								return err
							}
						}
						if err := commonFs.Rename(commonFrom, commonTo); err == nil {
							return nil
						}
					}
				}
			}
		}

		// Everything is sad, do a copy and delete.
		var identity, sourceIdentity fs.FileInfo
		if noReplace {
			var err error
			identity, sourceIdentity, err = copyFileNoReplaceRecorded(method, src, dst, from, to, resources.src.file, nil, beforeCopy...)
			if err != nil {
				return err
			}
		} else {
			if _, err := dst.Lstat(to); err == nil {
				if err := dst.Remove(to); err != nil {
					return err
				}
			} else if !fs.IsNotExist(err) {
				return err
			}
			created, copied, source, err := copyFileContents(method, src, dst, from, to, true, resources.src.file, nil)
			if err != nil {
				if created {
					err = errors.Join(err, removePartialCopy(dst, to, copied))
				}
				return err
			}
			identity, sourceIdentity = copied, source
		}
		if err := verifyCopiedDestination(dst, to, identity, sourceIdentity.Size()); err != nil {
			return err
		}
		if err := verifyCopyIdentity(src, from, sourceIdentity); err != nil {
			return err
		}
		// Retain the complete archive if removing the source fails.
		return withPreparedTarget(src, from, from, func() error {
			if err := verifyCopyIdentity(src, from, sourceIdentity); err != nil {
				return err
			}
			if err := verifyCopiedDestination(dst, to, identity, sourceIdentity.Size()); err != nil {
				return err
			}
			return src.Remove(from)
		})
	})
}

// CopyNoReplace creates and synchronizes a new destination without replacing
// an existing file. It never removes the source.
func CopyNoReplace(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, beforeCopy ...func(int64) error) error {
	return CopyNoReplaceRecorded(method, src, dst, from, to, nil, beforeCopy...)
}

// CopyNoReplaceRecorded records the identity of the newly created object
// before writing data. On an ordinary error, remove only the same object.
func CopyNoReplaceRecorded(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, created func(fs.FileInfo) error, beforeCopy ...func(int64) error) error {
	resources, release := renameCoordination.acquire(src, dst, from, to)
	defer release()
	if err := requireAbsent(dst, to); err != nil {
		return err
	}
	if err := validateRenameEndpoints(resources, src, dst, from, to, true); err != nil {
		return err
	}
	return withWritableTargetDir(dst, to, func() error {
		_, _, err := copyFileNoReplaceRecorded(method, src, dst, from, to, resources.src.file, created, beforeCopy...)
		return err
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
		current, statErr := dst.Lstat(to)
		exclusive := fs.IsNotExist(statErr)
		if statErr != nil && !exclusive {
			return statErr
		}
		if !exclusive {
			if !current.IsRegular() {
				return fmt.Errorf("cannot overwrite non-regular destination: %s", to)
			}
			if dst.Type() == fs.FilesystemTypeBasic && resources.dst.file == nil {
				return fmt.Errorf("cannot establish destination identity: %s", to)
			}
		}
		created, identity, sourceIdentity, err := copyFileContents(method, src, dst, from, to, exclusive, resources.src.file, resources.dst.file)
		if err != nil {
			// Never unlink an existing overwritten file on error. Only
			// clean up an object created exclusively by this operation.
			if created {
				if cleanupErr := removePartialCopy(dst, to, identity); cleanupErr != nil {
					err = errors.Join(err, cleanupErr)
				}
			}
			return err
		}
		return verifyCopiedDestination(dst, to, identity, sourceIdentity.Size())
	}, func() error { return checkExistingCopyTarget(dst, to, resources.dst.file) })
}

// Windows prepares an existing destination by pathname before the copy.
// Recheck the leased object before that destructive preparation; the
// pathname check and subsequent Remove are not atomic against other writers.
func checkExistingCopyTarget(filesystem fs.Filesystem, name string, expected os.FileInfo) error {
	if filesystem.Type() != fs.FilesystemTypeBasic {
		return nil
	}
	info, err := filesystem.Lstat(name)
	if fs.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if expected == nil || !info.IsRegular() {
		return fmt.Errorf("cannot establish destination identity: %s", name)
	}
	actual, err := openPhysicalIdentity(filesystem, name)
	if err != nil {
		return err
	}
	if !os.SameFile(expected, actual) {
		return fmt.Errorf("destination was replaced before copy: %s", name)
	}
	return nil
}

// Prepare the parent and, on Windows, the existing destination.
func withPreparedTarget(filesystem fs.Filesystem, from, to string, f func() error, beforeOverwrite ...func() error) error {
	return withWritableTargetDir(filesystem, to, func() error {
		// On Windows, make sure the destination file is writeable (or we can't delete it)
		if build.IsWindows {
			for _, check := range beforeOverwrite {
				if err := check(); err != nil {
					return err
				}
			}
			filesystem.Chmod(to, 0o666)
			if !strings.EqualFold(from, to) {
				for _, check := range beforeOverwrite {
					if err := check(); err != nil {
						return err
					}
				}
				err := filesystem.Remove(to)
				if err != nil && !fs.IsNotExist(err) {
					return err
				}
			}
		}
		return f()
	})
}

func withWritableTargetDir(filesystem fs.Filesystem, to string, f func() error) (err error) {
	// Make sure the destination directory is writeable
	toDir := filepath.Dir(to)
	if info, statErr := filesystem.Stat(toDir); statErr == nil && info.IsDir() && info.Mode()&0o200 == 0 {
		if err := filesystem.Chmod(toDir, info.Mode()|0o200); err != nil {
			return err
		}
		defer func() {
			if restoreErr := filesystem.Chmod(toDir, info.Mode()); restoreErr != nil {
				// A completed rename must still publish its index
				// update. Report the separate permission failure,
				// without telling the caller that the move failed.
				slog.Warn("Failed to restore directory permissions", "directory", toDir, "error", restoreErr)
				if err != nil {
					err = errors.Join(err, restoreErr)
				}
			}
		}()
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

// Exclusive creation protects pre-existing archives; the callback records
// the opened object before writes. Validate both closed handles before
// returning success, retaining a substituted destination.
func copyFileNoReplaceRecorded(method fs.CopyRangeMethod, src, dst fs.Filesystem, from, to string, expectedSource os.FileInfo, created func(fs.FileInfo) error, beforeCopy ...func(int64) error) (identity, sourceIdentity fs.FileInfo, retErr error) {
	in, err := src.Open(from)
	if err != nil {
		return nil, nil, err
	}
	var out fs.File
	var opened fs.FileInfo
	defer func() {
		if out != nil {
			if opened != nil {
				var statErr error
				identity, statErr = out.Stat()
				retErr = errors.Join(retErr, statErr)
			}
			retErr = errors.Join(retErr, out.Close())
		}
		retErr = errors.Join(retErr, in.Close())
		if retErr != nil && opened != nil {
			current, err := dst.Lstat(to)
			if err == nil && dst.SameFile(fs.PhysicalFileInfo(opened), fs.PhysicalFileInfo(current)) {
				retErr = errors.Join(retErr, dst.Remove(to))
			}
		}
		if retErr == nil {
			retErr = verifyCopiedDestination(dst, to, identity, sourceIdentity.Size())
		}
	}()
	sourceIdentity, err = in.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !sourceIdentity.IsRegular() {
		return nil, nil, errors.New("non-regular archive source")
	}
	if expectedSource != nil {
		actual, ok := fs.NativeFileInfoFromHandle(sourceIdentity)
		if !ok || !os.SameFile(expectedSource, actual) {
			return nil, nil, fmt.Errorf("source was replaced before copy: %s", from)
		}
	}
	for _, check := range beforeCopy {
		if err := check(sourceIdentity.Size()); err != nil {
			return nil, nil, err
		}
	}
	out, err = dst.OpenFile(to, fs.OptWriteOnly|fs.OptCreate|fs.OptExclusive, sourceIdentity.Mode()&fs.ModePerm)
	if err != nil {
		return nil, nil, err
	}
	opened, err = out.Stat()
	if err != nil {
		return nil, nil, err
	}
	if created != nil {
		if err := created(opened); err != nil {
			return nil, nil, err
		}
	}
	if err := fs.CopyRange(method, in, out, 0, 0, sourceIdentity.Size()); err != nil {
		return nil, nil, err
	}
	return nil, sourceIdentity, out.Sync()
}

// copyFileContents copies the contents of the file named src to the file named
// by dst. The file will be created if it does not already exist. If the
// destination file exists, all its contents will be replaced by the contents
// of the source file.
func copyFileContents(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, src, dst string, exclusive bool, expectedSource, expectedDestination os.FileInfo) (created bool, identity, sourceIdentity fs.FileInfo, err error) {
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
		// Open an existing destination without truncating it until
		// we have verified that the opened object is the one leased.
		out, err = dstFs.OpenFile(dst, fs.OptReadWrite, 0)
	}
	if err != nil {
		return
	}
	created = exclusive
	defer func() {
		var statErr error
		identity, statErr = out.Stat()
		if statErr != nil {
			err = errors.Join(err, statErr)
		}
		if closeErr := out.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if !exclusive {
		info, statErr := out.Stat()
		if statErr != nil {
			err = statErr
			return
		}
		if !info.IsRegular() {
			err = fmt.Errorf("cannot overwrite non-regular destination: %s", dst)
			return
		}
		if expectedDestination != nil {
			actual, ok := fs.NativeFileInfoFromHandle(info)
			if !ok || !os.SameFile(expectedDestination, actual) {
				err = fmt.Errorf("destination was replaced before copy: %s", dst)
				return
			}
		}
		if err = out.Truncate(0); err != nil {
			return
		}
	}
	err = fs.CopyRange(method, in, out, 0, 0, sourceIdentity.Size())
	return
}

// Check the copied destination after both handles have closed. Some
// systems finalize mtime on Close, so use physical identity and the expected
// length here, rather than comparing the pre-Close timestamp. This is a
// necessary check, not atomic compare-and-unlink against external writers.
func verifyCopiedDestination(filesystem fs.Filesystem, name string, identity fs.FileInfo, size int64) error {
	if identity == nil || identity.Size() != size {
		return fmt.Errorf("copied destination identity or length unavailable: %s", name)
	}
	current, err := filesystem.Lstat(name)
	if err != nil {
		return err
	}
	if !current.IsRegular() || current.Size() != size {
		return fmt.Errorf("copied destination changed: %s", name)
	}
	if expected, ok := fs.NativeFileInfoFromHandle(identity); ok {
		actual, err := openPhysicalIdentity(filesystem, name)
		if err != nil {
			return err
		}
		if !os.SameFile(expected, actual) || actual.Size() != size {
			return fmt.Errorf("file was replaced during copy: %s", name)
		}
	} else if filesystem.Type() != fs.FilesystemTypeFake || !filesystem.SameFile(fs.PhysicalFileInfo(identity), fs.PhysicalFileInfo(current)) {
		return fmt.Errorf("copied destination identity unavailable: %s", name)
	}
	return nil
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
	} else if filesystem.Type() != fs.FilesystemTypeFake || !filesystem.SameFile(fs.PhysicalFileInfo(identity), fs.PhysicalFileInfo(current)) {
		return fmt.Errorf("file identity mismatch: %s", name)
	}
	return nil
}

// Only clean up a destination created by this attempt, and only while the
// object still matches. This is not an atomic compare-and-unlink against
// external processes.
func removePartialCopy(dst fs.Filesystem, name string, identity fs.FileInfo) error {
	if identity == nil {
		return fmt.Errorf("partial copy identity unavailable: %s", name)
	}
	if err := verifyCopiedDestination(dst, name, identity, identity.Size()); err != nil {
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
