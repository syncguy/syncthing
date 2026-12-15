// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
)

func TestReplacementArchiveRollback(t *testing.T) {
	for _, mode := range []string{"rollback", "commit", "new-destination"} {
		t.Run(mode, func(t *testing.T) {
			root := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			archive := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			old := []byte("old image")
			if err := fs.WriteFile(root, "image", old, 0o600); err != nil {
				t.Fatal(err)
			}
			v := simple{folderFs: root, versionsFs: archive, keep: 5}
			finish, err := ArchiveForReplacement(v, "image")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := root.Lstat("image"); !fs.IsNotExist(err) {
				t.Fatal("old image not archived")
			}
			if mode == "new-destination" {
				if err := fs.WriteFile(root, "image", []byte("new"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			err = finish(mode == "commit")
			if (err != nil) != (mode == "new-destination") {
				t.Fatalf("finish: %v", err)
			}
			versions := findAllVersions(archive, "image")
			read := func(ffs fs.Filesystem, name string) []byte {
				fd, err := ffs.Open(name)
				if err != nil {
					t.Fatal(err)
				}
				defer fd.Close()
				data, err := io.ReadAll(fd)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			if mode == "rollback" {
				if len(versions) != 0 || !bytes.Equal(read(root, "image"), old) {
					t.Fatal("old image not restored")
				}
			} else {
				if len(versions) != 1 || !bytes.Equal(read(archive, versions[0]), old) {
					t.Fatal("archive not preserved")
				}
				if mode == "new-destination" && !bytes.Equal(read(root, "image"), []byte("new")) {
					t.Fatal("new destination overwritten")
				}
			}
		})
	}
}

// Use native files with distinct reported FS types so renameOrCopy takes
// its production copy fallback; no physical second volume is implied.
type archiveIOFaultFS struct {
	*archiveCapacityFS
	phase string
	fault error
}

type archiveIOFaultFile struct {
	fs.File
	phase string
	fault error
}

func (f *archiveIOFaultFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err == nil && (f.phase == "read" || f.phase == "source-close") {
		fd = &archiveIOFaultFile{File: fd, phase: f.phase, fault: f.fault}
	}
	return fd, err
}

func (f *archiveIOFaultFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.archiveCapacityFS.OpenFile(name, flags, mode)
	if err == nil && flags&fs.OptCreate != 0 && f.phase != "" {
		fd = &archiveIOFaultFile{File: fd, phase: f.phase, fault: f.fault}
	}
	return fd, err
}

func (f *archiveIOFaultFS) Remove(name string) error {
	if f.phase == "remove" {
		return f.fault
	}
	return f.Filesystem.Remove(name)
}

func (f *archiveIOFaultFile) Read(p []byte) (int, error) {
	if f.phase == "read" {
		return 0, f.fault
	}
	return f.File.Read(p)
}

func (f *archiveIOFaultFile) ReadAt(p []byte, off int64) (int, error) {
	if f.phase == "read" {
		return 0, f.fault
	}
	return f.File.ReadAt(p, off)
}

func (f *archiveIOFaultFile) Write(p []byte) (int, error) {
	if f.phase == "write" {
		return 0, f.fault
	}
	return f.File.Write(p)
}

func (f *archiveIOFaultFile) WriteAt(p []byte, off int64) (int, error) {
	if f.phase == "write" {
		return 0, f.fault
	}
	return f.File.WriteAt(p, off)
}

func (f *archiveIOFaultFile) Sync() error {
	if f.phase == "sync" {
		return f.fault
	}
	return f.File.Sync()
}

func (f *archiveIOFaultFile) Close() error {
	err := f.File.Close()
	if f.phase == "source-close" || f.phase == "destination-close" {
		return errors.Join(err, f.fault)
	}
	return err
}

func TestReplacementArchiveCopyFaults(t *testing.T) {
	for _, direction := range []string{"archive", "rollback"} {
		for _, phase := range []string{"read", "write", "sync", "source-close", "destination-close", "remove"} {
			t.Run(direction+"/"+phase, func(t *testing.T) {
				fault := errors.New("injected archive I/O failure")
				root := &archiveIOFaultFS{archiveCapacityFS: &archiveCapacityFS{Filesystem: fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()), typ: fs.FilesystemTypeBasic}, fault: fault}
				archive := &archiveIOFaultFS{archiveCapacityFS: &archiveCapacityFS{Filesystem: fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()), typ: fs.FilesystemTypeFake}, fault: fault}
				payload := bytes.Repeat([]byte("image"), 1024)
				const name = "image"
				now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.Local)
				tag := TagFilename(name, now.Format(TimeFormat))
				if err := fs.WriteFile(root, name, payload, 0o600); err != nil {
					t.Fatal(err)
				}
				prepare := func() (func(bool) error, error) {
					return prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, root, archive, name, TagFilename, nil, now)
				}
				check := func(ffs fs.Filesystem, path string) {
					t.Helper()
					fd, err := ffs.Open(path)
					if err != nil {
						t.Fatal(err)
					}
					got, err := io.ReadAll(fd)
					if err := errors.Join(err, fd.Close()); err != nil || !bytes.Equal(got, payload) {
						t.Fatalf("wrong bytes at %s: %v", path, err)
					}
				}
				absent := func(ffs fs.Filesystem, path string) {
					t.Helper()
					if _, err := ffs.Lstat(path); !fs.IsNotExist(err) {
						t.Fatalf("failed copy stranded destination %s: %v", path, err)
					}
				}
				src, dst := root, archive
				srcName, dstName := name, tag
				var finish func(bool) error
				var err error
				if direction == "rollback" {
					finish, err = prepare()
					if err != nil {
						t.Fatal(err)
					}
					src, dst = archive, root
					srcName, dstName = tag, name
				}
				switch phase {
				case "read", "source-close", "remove":
					src.phase = phase
				default:
					dst.phase = phase
				}
				if direction == "rollback" {
					err = finish(false)
				} else {
					finish, err = prepare()
				}
				if !errors.Is(err, fault) {
					t.Fatalf("wrong I/O fault: %v", err)
				}
				src.phase, dst.phase = "", ""
				check(src, srcName)
				if phase == "remove" {
					// Both copies are complete. Never discard the archive
					// just because removing the old pathname failed.
					check(dst, dstName)
					return
				}
				absent(dst, dstName)
				if direction == "rollback" {
					err = finish(false)
				} else {
					finish, err = prepare()
				}
				if err != nil {
					t.Fatalf("retry failed: %v", err)
				}
				check(dst, dstName)
				absent(src, srcName)
			})
		}
	}
}

type auditRestoreFaultFS struct {
	fs.Filesystem
	phase, name string
	fault       error
}

func (f *auditRestoreFaultFS) Lstat(name string) (fs.FileInfo, error) {
	if f.phase == "lookup" && name == f.name {
		return nil, f.fault
	}
	return f.Filesystem.Lstat(name)
}

func (f *auditRestoreFaultFS) Open(name string) (fs.File, error) {
	if f.phase == "copy" && name == f.name {
		return nil, f.fault
	}
	return f.Filesystem.Open(name)
}

func (f *auditRestoreFaultFS) Rename(from, to string) error {
	if f.phase == "install" && from == fs.TempName(to+".restore") {
		return f.fault
	}
	return f.Filesystem.Rename(from, to)
}

func TestAudit048RestoreFaultRetainsBothVersions(t *testing.T) {
	for _, mode := range []string{"lookup", "copy", "install"} {
		t.Run(mode, func(t *testing.T) {
			root := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			archive := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			const name = "image"
			stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
			tagged := TagFilename(name, stamp.In(time.Local).Format(TimeFormat))
			for _, item := range []struct {
				filesystem fs.Filesystem
				name       string
				data       []byte
			}{
				{root, name, []byte("current image")},
				{archive, tagged, []byte("previous image")},
			} {
				if err := fs.WriteFile(item.filesystem, item.name, item.data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			fault := errors.New("injected restore failure")
			v := simple{folderFs: root, versionsFs: archive, keep: 5}
			if mode == "install" {
				v.folderFs = &auditRestoreFaultFS{Filesystem: root, phase: mode, name: name, fault: fault}
			} else {
				v.versionsFs = &auditRestoreFaultFS{Filesystem: archive, phase: mode, name: tagged, fault: fault}
			}
			if err := v.Restore(name, stamp); !errors.Is(err, fault) {
				t.Fatalf("expected original error, got %v", err)
			}
			for _, item := range []struct {
				filesystem fs.Filesystem
				name       string
				want       string
			}{
				{root, name, "current image"},
				{archive, tagged, "previous image"},
			} {
				fd, err := item.filesystem.Open(item.name)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(fd)
				closeErr := fd.Close()
				if err != nil || closeErr != nil || string(data) != item.want {
					t.Fatalf("restore failure changed %s: %q, %v, %v", item.name, data, err, closeErr)
				}
			}
		})
	}
}

type audit056RestoreCopyFS struct {
	fs.Filesystem
	temp  string
	armed bool
	fault error
}

func (f *audit056RestoreCopyFS) Lstat(name string) (fs.FileInfo, error) {
	if f.armed && name == f.temp {
		f.armed = false
		return nil, f.fault
	}
	return f.Filesystem.Lstat(name)
}

func TestAudit056EarlyRestoreCopy(t *testing.T) {
	for _, mode := range []string{"post-copy-lstat", "occupied", "foreign-substitute"} {
		t.Run(mode, func(t *testing.T) {
			root := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			archive := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			const name = "image"
			stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
			tagged := TagFilename(name, stamp.In(time.Local).Format(TimeFormat))
			temp := fs.TempName(name + ".restore")
			current, selected := []byte("current generation"), []byte("archive generation")
			write := func(filesystem fs.Filesystem, path string, data []byte) {
				t.Helper()
				if err := fs.WriteFile(filesystem, path, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			check := func(filesystem fs.Filesystem, path string, want []byte) {
				t.Helper()
				fd, err := filesystem.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(fd)
				if err := errors.Join(err, fd.Close()); err != nil || !bytes.Equal(data, want) {
					t.Fatalf("wrong contents at %s: %v", path, err)
				}
			}
			write(root, name, current)
			write(archive, tagged, selected)
			fault := errors.New("injected first Lstat after copy")
			wrapper := &audit056RestoreCopyFS{Filesystem: root, temp: temp, fault: fault}
			v := simple{folderFs: wrapper, versionsFs: archive, keep: 5, copyRangeMethod: fs.CopyRangeMethodStandard}
			var record []byte
			if mode == "occupied" {
				write(root, temp, []byte("foreign"))
			}
			pending, err := RestoreWithJournal(t.Context(), v, name, stamp, func(data []byte) error {
				record = bytes.Clone(data)
				wrapper.armed = true
				return nil
			}, func() error { return errors.New("unexpected commit") })
			if err == nil {
				t.Fatal("expected early restore failure")
			}
			check(root, name, current)
			check(archive, tagged, selected)
			if mode == "occupied" {
				if pending || len(record) != 0 {
					t.Fatal("foreign temp acquired a restore journal")
				}
				check(root, temp, []byte("foreign"))
				if err := root.Remove(temp); err != nil {
					t.Fatal(err)
				}
			} else {
				if !pending || !errors.Is(err, fault) || len(record) == 0 {
					t.Fatalf("early temp was not durably recorded: %v", err)
				}
				if mode == "foreign-substitute" {
					if err := root.Rename(temp, "retained-copy"); err != nil {
						t.Fatal(err)
					}
					write(root, temp, selected)
					if err := RecoverRestore(t.Context(), v, name, record); err == nil {
						t.Fatal("equal-byte foreign temp accepted")
					}
					check(root, temp, selected)
					check(root, "retained-copy", selected)
					return
				}
				if err := RecoverRestore(t.Context(), v, name, record); err != nil {
					t.Fatal(err)
				}
				if _, err := root.Lstat(temp); !fs.IsNotExist(err) {
					t.Fatal("recorded temp not reclaimed")
				}
			}
			v.folderFs = root
			pending, err = RestoreWithJournal(t.Context(), v, name, stamp, func([]byte) error { return nil }, func() error { return nil })
			if pending || err != nil {
				t.Fatalf("restore retry: pending=%t err=%v", pending, err)
			}
			check(root, name, selected)
		})
	}
}
