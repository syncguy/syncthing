// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"errors"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestTempFileReusedTailWithoutSparse(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	fd, err := ffs.Create("temp")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeExactAt(fd, []byte("abcdefgh"), 0); err != nil {
		fd.Close()
		t.Fatal(err)
	}
	if err := fd.Close(); err != nil {
		t.Fatal(err)
	}
	s := sharedPullerState{
		fs: ffs, tempName: "temp", reused: 1, ignorePerms: true,
		file: protocol.FileInfo{Name: "target", Size: 4},
	}
	if _, err := s.tempFile(); err != nil {
		t.Fatal(err)
	}
	if closed, err := s.finalClose(); !closed || err != nil {
		t.Fatalf("close: %v, %v", closed, err)
	}
	fd, err = ffs.Open("temp")
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	info, err := fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 4 {
		t.Fatalf("size %d, want 4", info.Size())
	}
	buf := make([]byte, 4)
	if err := readExactAt(fd, buf, 0); err != nil || string(buf) != "abcd" {
		t.Fatalf("contents %q, err %v", buf, err)
	}
}

func TestTempFileSparsePrepared(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	s := sharedPullerState{
		fs: ffs, tempName: "temp", sparse: true, ignorePerms: true,
		file: protocol.FileInfo{Name: "target", Size: 4096},
	}
	w, err := s.tempFile()
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4096)
	if err := readExactAt(w.fd, buf, 0); err != nil || !bytes.Equal(buf, make([]byte, len(buf))) {
		s.finalClose()
		t.Fatalf("sparse temp is not zero-filled: %v", err)
	}
	if closed, err := s.finalClose(); !closed || err != nil {
		t.Fatalf("close: %v, %v", closed, err)
	}
}

func TestTempFileFinalSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int64
		data string
		ok   bool
	}{
		{"empty", 0, "", true},
		{"exact", 4, "abcd", true},
		{"short", 4, "ab", false},
		{"long", 4, "abcde", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			s := sharedPullerState{
				fs: ffs, tempName: "temp", ignorePerms: true,
				file: protocol.FileInfo{Name: "target", Size: tc.size},
			}
			if tc.data != "" {
				w, err := s.tempFile()
				if err != nil {
					t.Fatal(err)
				}
				if err := writeExactAt(w, []byte(tc.data), 0); err != nil {
					s.fail(err)
					s.finalClose()
					t.Fatal(err)
				}
			}
			if closed, err := s.finalClose(); !closed || (err == nil) != tc.ok {
				t.Fatalf("close: %v, %v; success expected %v", closed, err, tc.ok)
			}
			info, err := ffs.Stat("temp")
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() != int64(len(tc.data)) {
				t.Fatalf("final close modified file size: %d", info.Size())
			}
		})
	}
}

type truncateErrorFS struct {
	fs.Filesystem
	err    error
	closed bool
}

type truncateErrorFile struct {
	fs.File
	owner *truncateErrorFS
}

func (f *truncateErrorFS) OpenFile(name string, flags int, mode fs.FileMode) (fs.File, error) {
	fd, err := f.Filesystem.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	return &truncateErrorFile{File: fd, owner: f}, nil
}

func (f *truncateErrorFile) Truncate(int64) error { return f.owner.err }
func (f *truncateErrorFile) Close() error {
	f.owner.closed = true
	return f.File.Close()
}

func TestTempFileSparseTruncateFailure(t *testing.T) {
	injected := errors.New("injected truncate error")
	ffs := &truncateErrorFS{
		Filesystem: fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir()),
		err:        injected,
	}
	s := sharedPullerState{
		fs: ffs, tempName: "temp", sparse: true, ignorePerms: true,
		file: protocol.FileInfo{Name: "target", Size: 4096},
	}
	if w, err := s.tempFile(); w != nil || !errors.Is(err, injected) {
		t.Fatalf("writer %v, err %v", w, err)
	}
	if !ffs.closed {
		t.Fatal("descriptor leaked after failed truncate")
	}
	if closed, err := s.finalClose(); !closed || !errors.Is(err, injected) {
		t.Fatalf("close: %v, %v", closed, err)
	}
}
