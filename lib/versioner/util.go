// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/syncthing/syncthing/internal/fsutil"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/stringutil"
)

var (
	ErrDirectory         = errors.New("cannot restore on top of a directory")
	errNotFound          = errors.New("version not found")
	errFileAlreadyExists = errors.New("file already exists")
)

const (
	DefaultPath = ".stversions"
)

// TagFilename inserts ~tag just before the extension of the filename.
func TagFilename(name, tag string) string {
	dir, file := filepath.Dir(name), filepath.Base(name)
	ext := filepath.Ext(file)
	withoutExt := file[:len(file)-len(ext)]
	return filepath.Join(dir, withoutExt+"~"+tag+ext)
}

var tagExp = regexp.MustCompile(`.*~([^~.]+)(?:\.[^.]+)?$`)

// extractTag returns the tag from a filename, whether at the end or middle.
func extractTag(path string) string {
	match := tagExp.FindStringSubmatch(path)
	// match is []string{"whole match", "submatch"} when successful

	if len(match) != 2 {
		return ""
	}
	return match[1]
}

// UntagFilename returns the filename without tag, and the extracted tag
func UntagFilename(path string) (string, string) {
	ext := filepath.Ext(path)
	versionTag := extractTag(path)

	// Files tagged with old style tags cannot be untagged.
	if versionTag == "" {
		return "", ""
	}

	// Old style tag
	if strings.HasSuffix(ext, versionTag) {
		return strings.TrimSuffix(path, "~"+versionTag), versionTag
	}

	withoutExt := path[:len(path)-len(ext)-len(versionTag)-1]
	name := withoutExt + ext
	return name, versionTag
}

func retrieveVersions(fileSystem fs.Filesystem) (map[string][]FileVersion, error) {
	files := make(map[string][]FileVersion)

	err := fileSystem.Walk(".", func(path string, f fs.FileInfo, err error) error {
		// Skip root (which is ok to be a symlink)
		if path == "." {
			return nil
		}

		// Skip walking if we cannot walk...
		if err != nil {
			return err
		}

		// Ignore symlinks
		if f.IsSymlink() {
			return fs.SkipDir
		}

		// No records for directories
		if f.IsDir() {
			return nil
		}

		modTime := f.ModTime().Truncate(time.Second)

		path = osutil.NormalizedFilename(path)

		name, tag := UntagFilename(path)
		// Something invalid, assume it's an untagged file (trashcan versioner stuff)
		if name == "" || tag == "" {
			files[path] = append(files[path], FileVersion{
				VersionTime: modTime,
				ModTime:     modTime,
				Size:        f.Size(),
			})
			return nil
		}

		versionTime, err := time.ParseInLocation(TimeFormat, tag, time.Local)
		if err != nil {
			// Can't parse it, welp, continue
			return nil
		}

		files[name] = append(files[name], FileVersion{
			VersionTime: versionTime,
			ModTime:     modTime,
			Size:        f.Size(),
		})

		return nil
	})
	if err != nil {
		return nil, err
	}

	return files, nil
}

type fileTagger func(string, string) string

func archiveFile(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, filePath string, tagger fileTagger, reserve ...config.Size) error {
	_, err := archiveFileWithPath(method, srcFs, dstFs, filePath, tagger, reserve...)
	return err
}

// Return the exact archive name on success; recovery must not guess by time.
func archiveFileWithPath(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, filePath string, tagger fileTagger, reserve ...config.Size) (string, error) {
	return archiveFileWithPathAt(method, srcFs, dstFs, filePath, tagger, time.Now(), reserve...)
}

func archiveFileWithPathAt(method fs.CopyRangeMethod, srcFs, dstFs fs.Filesystem, filePath string, tagger fileTagger, now time.Time, reserve ...config.Size) (string, error) {
	filePath = osutil.NativeFilename(filePath)
	info, err := srcFs.Lstat(filePath)
	if fs.IsNotExist(err) {
		l.Debugln("not archiving nonexistent file", filePath)
		return "", nil
	} else if err != nil {
		return "", err
	}
	if info.IsSymlink() {
		panic("bug: attempting to version a symlink")
	}

	_, err = dstFs.Stat(".")
	if err != nil {
		if fs.IsNotExist(err) {
			slog.Debug("Creating versions dir")
			err := dstFs.MkdirAll(".", fs.ModePerm)
			if err != nil {
				return "", err
			}
			_ = dstFs.Hide(".")
		} else {
			return "", err
		}
	}

	file := filepath.Base(filePath)
	inFolderPath := filepath.Dir(filePath)
	err = dupDirTree(srcFs, dstFs, inFolderPath)
	if err != nil {
		l.Debugln("archiving", filePath, err)
		return "", err
	}

	ver := tagger(file, now.Format(TimeFormat))
	dst := filepath.Join(inFolderPath, ver)
	l.Debugln("archiving", filePath, "moving to", dst)
	if ver == file {
		// Trashcan intentionally retains only the last version.
		err = osutil.RenameOrCopy(method, srcFs, dstFs, filePath, dst)
	} else {
		err = osutil.RenameOrCopyNoReplace(method, srcFs, dstFs, filePath, dst, archiveCopySpaceCheck(dstFs, dst, reserve...))
	}
	if err != nil {
		return "", err
	}

	mtime := info.ModTime()
	// If it's a trashcan versioner type thing, then it does not have version time in the name
	// so use mtime for that.
	if ver == file {
		mtime = now
	}

	_ = dstFs.Chtimes(dst, mtime, mtime)
	return dst, nil
}

// The check is evaluated only for a real copy fallback, not a cheap
// same-volume rename. Use the destination parent, which can be on a
// different volume from the source or the folder root.
func archiveCopySpaceCheck(dst fs.Filesystem, name string, reserve ...config.Size) func(int64) error {
	return func(size int64) error {
		if size < 0 {
			return errors.New("invalid archive source size")
		}
		if len(reserve) == 0 || reserve[0].BaseValue() <= 0 {
			return nil
		}
		usage, err := dst.Usage(filepath.Dir(name))
		if err != nil {
			return fmt.Errorf("checking archive destination space: %w", err)
		}
		if uint64(size) > usage.Free {
			return errors.New("insufficient space for archive copy")
		}
		usage.Free -= uint64(size)
		if reserve[0].Percentage() && usage.Total == 0 {
			return errors.New("unknown archive volume capacity")
		}
		if err := config.CheckFreeSpace(reserve[0], usage); err != nil {
			return fmt.Errorf("insufficient archive destination reserve: %w", err)
		}
		return nil
	}
}

// dupDirTree ensures folderPath exists in dstFs, copying permissions mostly
// from srcFs. Permissions are altered to have the user read, write, and
// execute bits set so that Syncthing file operations are possible within
// the destination directory.
//
// We want to retain the source group and other bits so that we do not
// inadvertently open up a directory for users who shouldn't have access to
// it, but we do not consider it a security issue to open up the permissions
// for the current user.
//
// This is based on os.MkdirAll with our srcFs adjustments.
func dupDirTree(srcFs, dstFs fs.Filesystem, path string) error {
	const (
		allPerms    = 0o777
		minDirPerms = 0o700
	)

	// Fast path: if we can tell whether path is a directory or file, stop with success or error.
	if dir, err := dstFs.Lstat(path); err == nil {
		if !dir.IsDir() {
			return errors.New("destination exists but is not a directory")
		}
		if dir.Mode()&minDirPerms != minDirPerms {
			// We want all the required permission bits set
			_ = dstFs.Chmod(path, dir.Mode()&allPerms|minDirPerms)
		}
		return nil
	}

	// Slow path: make sure parent exists and then call Mkdir for path.

	// Extract the parent folder from path by first removing any trailing
	// path separator and then scanning backward until finding a path
	// separator or reaching the beginning of the string.
	i := len(path) - 1
	for i >= 0 && os.IsPathSeparator(path[i]) {
		i--
	}
	for i >= 0 && !os.IsPathSeparator(path[i]) {
		i--
	}
	if i < 0 {
		i = 0
	}

	// If there is a parent directory, and it is not the volume name,
	// recurse to ensure parent directory exists.
	if parent := path[:i]; len(parent) > len(filepath.VolumeName(path)) {
		if err := dupDirTree(srcFs, dstFs, parent); err != nil {
			return err
		}
	}

	// Parent now exists; invoke Mkdir and use its result.
	srcPerms := fs.FileMode(minDirPerms)
	if srcDir, err := srcFs.Lstat(path); err == nil {
		srcPerms = srcDir.Mode()&allPerms | minDirPerms
	}
	if err := dstFs.Mkdir(path, srcPerms); err != nil {
		// Handle arguments like "foo/." by
		// double-checking that directory doesn't exist.
		dir, err1 := dstFs.Lstat(path)
		if err1 == nil && dir.IsDir() {
			return nil
		}
		return err
	}

	// Extra chmod to ensure our permissions override umask
	_ = dstFs.Chmod(path, srcPerms)

	return nil
}

// Restore only a pre-existing requested version. In particular, a version
// created while saving the current file must never satisfy the lookup.
func restoreFile(method fs.CopyRangeMethod, src, dst fs.Filesystem, filePath string, versionTime time.Time, tagger fileTagger, journal ...*restoreJournal) (retErr error) {
	filePath = osutil.NativeFilename(filePath)
	versionTime = versionTime.Truncate(time.Second)
	tagged := tagger(filePath, versionTime.In(time.Local).Format(TimeFormat))
	trash := tagged == filePath
	sourceFile := tagged
	source, err := src.Lstat(sourceFile)
	if err != nil && !fs.IsNotExist(err) {
		return err
	}
	if !trash && (fs.IsNotExist(err) || !source.IsRegular()) {
		sourceFile = filePath
		source, err = src.Lstat(sourceFile)
		if err != nil && !fs.IsNotExist(err) {
			return err
		}
	}
	if fs.IsNotExist(err) || !source.IsRegular() ||
		(sourceFile == filePath && !source.ModTime().Truncate(time.Second).Equal(versionTime)) {
		return errNotFound
	}

	// Never remove a current object while a source lookup, copy or metadata
	// operation can still fail. Prepare an exclusive, synchronized copy.
	current, err := dst.Lstat(filePath)
	if err != nil && !fs.IsNotExist(err) {
		return err
	}
	if current != nil && current.IsDir() {
		return ErrDirectory
	}
	if current != nil && !current.IsRegular() && !current.IsSymlink() {
		return errors.New("unsupported restore destination type")
	}
	if err := dst.MkdirAll(filepath.Dir(filePath), fs.ModePerm); err != nil {
		return err
	}
	temp := fs.TempName(filePath + ".restore")
	if len(journal) != 0 {
		err = osutil.CopyNoReplaceRecorded(method, src, dst, sourceFile, temp, func(opened fs.FileInfo) error {
			return journal[0].copyCreated(src, dst, filePath, sourceFile, temp, versionTime, trash, opened)
		})
	} else {
		err = osutil.CopyNoReplace(method, src, dst, sourceFile, temp)
	}
	if err != nil {
		return fmt.Errorf("preparing restore: %w", err)
	}
	prepared, err := dst.Lstat(temp)
	if err != nil {
		return err
	}
	// Cleanup only the object this attempt created. If rollback is
	// ambiguous, keep every remaining copy for reconciliation.
	keepTemp := false
	defer func() {
		if !keepTemp {
			if info, err := dst.Lstat(temp); err == nil && dst.SameFile(fs.PhysicalFileInfo(info), fs.PhysicalFileInfo(prepared)) {
				retErr = errors.Join(retErr, dst.Remove(temp))
			}
		}
	}()
	if !prepared.IsRegular() || prepared.Size() != source.Size() {
		return errors.New("restore copy geometry changed")
	}
	if err := dst.Chtimes(temp, source.ModTime(), source.ModTime()); err != nil {
		return err
	}
	same := func(filesystem fs.Filesystem, name string, expected fs.FileInfo) error {
		info, err := filesystem.Lstat(name)
		if err != nil {
			return err
		}
		if !filesystem.SameFile(fs.PhysicalFileInfo(info), fs.PhysicalFileInfo(expected)) ||
			info.Size() != expected.Size() || !info.ModTime().Equal(expected.ModTime()) {
			return errors.New("restore object changed")
		}
		return nil
	}
	if err := same(src, sourceFile, source); err != nil {
		return err
	}

	var finishOld func(bool) error
	var installed bool
	// On failure move only the prepared target away, then restore the
	// exact previous object. Never overwrite a third object during rollback.
	defer func() {
		if retErr == nil {
			return
		}
		if installed {
			// Do not discard the restored bytes if archive consumption had an
			// ambiguous outcome. Retain both generations for reconciliation.
			if err := same(src, sourceFile, source); err != nil {
				keepTemp = true
				retErr = errors.Join(retErr, fmt.Errorf("restore rollback refused: source archive unconfirmed: %w", err))
				return
			}
			info, err := dst.Lstat(filePath)
			if err != nil || !dst.SameFile(fs.PhysicalFileInfo(info), fs.PhysicalFileInfo(prepared)) {
				keepTemp = true
				retErr = errors.Join(retErr, errors.New("restore rollback refused: target identity changed"))
				return
			}
			if _, err := dst.Lstat(temp); !fs.IsNotExist(err) {
				keepTemp = true
				retErr = errors.Join(retErr, errors.New("restore rollback refused: temporary occupied"))
				return
			}
			if err := dst.Rename(filePath, temp); err != nil {
				keepTemp = true
				retErr = errors.Join(retErr, fmt.Errorf("moving failed restore aside: %w", err))
				return
			}
		}
		if finishOld != nil {
			if err := finishOld(false); err != nil {
				keepTemp = true
				retErr = errors.Join(retErr, err)
			}
		}
	}()
	now := time.Now()
	backup := ""
	plannedBackup := ""
	if current != nil {
		switch {
		case current.IsSymlink():
			plannedBackup = fs.TempName(filePath + ".restore-link")
		case trash:
			plannedBackup = fs.TempName(filePath)
		default:
			if tagger(filePath, now.Format(TimeFormat)) == sourceFile {
				now = now.Add(time.Second)
			}
			plannedBackup = tagger(filePath, now.Format(TimeFormat))
		}
	}
	if len(journal) != 0 {
		if err := journal[0].prepare(src, dst, filePath, sourceFile, temp, plannedBackup, versionTime, now, trash, source, prepared, current); err != nil {
			return err
		}
	}
	if current != nil {
		if err := same(dst, filePath, current); err != nil {
			return err
		}
		if current.IsSymlink() {
			linkBackup := fs.TempName(filePath + ".restore-link")
			if _, err := dst.Lstat(linkBackup); !fs.IsNotExist(err) {
				return errFileAlreadyExists
			}
			if err := dst.Rename(filePath, linkBackup); err != nil {
				return err
			}
			finishOld = func(success bool) error {
				if err := same(dst, linkBackup, current); err != nil {
					return err
				}
				if success {
					return dst.Remove(linkBackup)
				}
				if _, err := dst.Lstat(filePath); !fs.IsNotExist(err) {
					return errFileAlreadyExists
				}
				return dst.Rename(linkBackup, filePath)
			}
		} else {
			archiveTagger := tagger
			if trash {
				archiveTagger = func(name, _ string) string { return fs.TempName(name) }
				backup = fs.TempName(filePath)
			} else {
				// The selected archive may have been created this second.
				// Never overwrite it or mistake the current file for it.
				if tagger(filePath, now.Format(TimeFormat)) == sourceFile {
					now = now.Add(time.Second)
				}
			}
			finishOld, err = prepareReplacementArchiveAt(method, dst, src, filePath, archiveTagger, nil, now)
			if err != nil {
				return fmt.Errorf("archiving current file: %w", err)
			}
		}
	}
	if len(journal) != 0 {
		if err := journal[0].sealBackup(src, dst); err != nil {
			return err
		}
	}
	if _, err := dst.Lstat(filePath); !fs.IsNotExist(err) {
		if err != nil {
			return err
		}
		return errFileAlreadyExists
	}
	if err := dst.Rename(temp, filePath); err != nil {
		return fmt.Errorf("installing restored file: %w", err)
	}
	installed = true
	if err := same(src, sourceFile, source); err != nil {
		return err
	}
	if backup != "" {
		// Trashcan keeps one version. Only replace the requested archive
		// after the working copy has been successfully installed.
		if err := src.Rename(backup, filePath); err != nil {
			return fmt.Errorf("finishing trashcan restore: %w", err)
		}
	} else {
		if err := src.Remove(sourceFile); err != nil {
			return fmt.Errorf("removing restored archive: %w", err)
		}
	}
	// The new working file and archive are committed. Link cleanup must
	// not trigger a rollback after consuming the requested version.
	if finishOld != nil {
		if err := finishOld(true); err != nil {
			slog.Warn("Restore committed; retained backup", slogutil.Error(err))
		}
	}
	return nil
}

func versionerFsFromFolderCfg(cfg config.FolderConfiguration) (versionsFs fs.Filesystem) {
	folderFs := cfg.Filesystem()
	if cfg.Versioning.FSPath == "" {
		versionsFs = fs.NewFilesystem(folderFs.Type(), filepath.Join(folderFs.URI(), DefaultPath))
	} else if cfg.Versioning.FSType == config.FilesystemTypeBasic {
		// Expand any leading tildes for basic filesystems,
		// before checking for absolute paths.
		path, err := fs.ExpandTilde(cfg.Versioning.FSPath)
		if err != nil {
			path = cfg.Versioning.FSPath
		}
		// We only know how to deal with relative folders for
		// basic filesystems, as that's the only one we know
		// how to check if it's absolute or relative.
		if !filepath.IsAbs(path) {
			path = filepath.Join(folderFs.URI(), path)
		}
		versionsFs = fs.NewFilesystem(cfg.Versioning.FSType.ToFS(), path)
	} else {
		versionsFs = fs.NewFilesystem(cfg.Versioning.FSType.ToFS(), cfg.Versioning.FSPath)
	}
	l.Debugf("%s (%s) folder using %s (%s) versioner dir", folderFs.URI(), folderFs.Type(), versionsFs.URI(), versionsFs.Type())
	return
}

func findAllVersions(fs fs.Filesystem, filePath string) []string {
	inFolderPath := filepath.Dir(filePath)
	file := filepath.Base(filePath)

	// Glob according to the new file~timestamp.ext pattern.
	pattern := filepath.Join(inFolderPath, TagFilename(file, timeGlob))
	versions, err := fsutil.Glob(fs, pattern)
	if err != nil {
		slog.Warn("Failed to glob for versions", slog.String("pattern", pattern), slogutil.Error(err))
		return nil
	}
	versions = stringutil.UniqueTrimmedStrings(versions)
	slices.Sort(versions)

	return versions
}

func clean(ctx context.Context, versionsFs fs.Filesystem, toRemove func([]string, time.Time) []string) error {
	l.Debugln("Versioner clean: Cleaning", versionsFs)

	if _, err := versionsFs.Stat("."); fs.IsNotExist(err) {
		// There is no need to clean a nonexistent dir.
		return nil
	}

	versionsPerFile := make(map[string][]string)
	dirTracker := make(emptyDirTracker)

	walkFn := func(path string, f fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if f.IsDir() && !f.IsSymlink() {
			dirTracker.addDir(path)
			return nil
		}

		// Regular file, or possibly a symlink.
		dirTracker.addFile(path)

		name, _ := UntagFilename(path)
		if name == "" {
			return nil
		}

		versionsPerFile[name] = append(versionsPerFile[name], path)

		return nil
	}

	if err := versionsFs.Walk(".", walkFn); err != nil {
		if !errors.Is(err, context.Canceled) {
			slog.WarnContext(ctx, "Failed to scan versions directory", slogutil.Error(err))
		}
		return err
	}

	for _, versionList := range versionsPerFile {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		cleanVersions(versionsFs, versionList, toRemove)
	}

	dirTracker.deleteEmptyDirs(versionsFs)

	l.Debugln("Cleaner: Finished cleaning", versionsFs)
	return nil
}

func cleanVersions(versionsFs fs.Filesystem, versions []string, toRemove func([]string, time.Time) []string) {
	l.Debugln("Versioner: Expiring versions", versions)
	for _, file := range toRemove(versions, time.Now()) {
		if err := versionsFs.Remove(file); err != nil {
			slog.Warn("Failed to remove versioned file during cleanup", slogutil.FilePath(file), slogutil.Error(err))
		}
	}
}

// cleanByAgeAndSize removes expired versions, then the oldest remaining versions
// until their total size fits within maxSize. Nonpositive limits are disabled.
func cleanByAgeAndSize(ctx context.Context, versionsFs fs.Filesystem, cleanoutDays int, maxSize int64, versionTime func(string, fs.FileInfo) (time.Time, bool)) error {
	if cleanoutDays <= 0 && maxSize <= 0 {
		return nil
	}

	if _, err := versionsFs.Lstat("."); fs.IsNotExist(err) {
		return nil
	}

	cutoff := time.Now().Add(time.Duration(-24*cleanoutDays) * time.Hour)
	dirTracker := make(emptyDirTracker)
	type candidate struct {
		path        string
		size        int64
		versionTime time.Time
	}
	var files []candidate
	var totalSize int64

	walkFn := func(path string, info fs.FileInfo, err error) error {
		if err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if info.IsDir() && !info.IsSymlink() {
			dirTracker.addDir(path)
			return nil
		}

		stamp, ok := versionTime(path, info)
		if !ok {
			dirTracker.addFile(path)
			return nil
		}
		if cleanoutDays > 0 && stamp.Before(cutoff) {
			// The file is too old; remove it.
			err = versionsFs.Remove(path)
		} else {
			// Remember candidates for size cleanup, or mark the directory
			// as nonempty when there is no size limit.
			if maxSize > 0 {
				files = append(files, candidate{path, info.Size(), stamp})
				totalSize += info.Size()
			} else {
				dirTracker.addFile(path)
			}
		}
		return err
	}

	if err := versionsFs.Walk(".", walkFn); err != nil {
		return err
	}

	if maxSize > 0 && totalSize > maxSize {
		sort.Slice(files, func(i, j int) bool {
			if files[i].versionTime.Equal(files[j].versionTime) {
				return files[i].path < files[j].path
			}
			return files[i].versionTime.Before(files[j].versionTime)
		})
	}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if maxSize > 0 && totalSize > maxSize {
			if err := versionsFs.Remove(file.path); err != nil {
				return err
			}
			totalSize -= file.size
		} else {
			dirTracker.addFile(file.path)
		}
	}

	dirTracker.deleteEmptyDirs(versionsFs)

	return nil
}
