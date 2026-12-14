// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"testing"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

type nativeSourceMutationFS struct {
	fs.Filesystem
	afterRead func()
	reads     int
}

func (f *nativeSourceMutationFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil {
		return nil, err
	}
	return &nativeSourceMutationFile{File: fd, owner: f}, nil
}

type nativeSourceMutationFile struct {
	fs.File
	owner *nativeSourceMutationFS
}

func (f *nativeSourceMutationFile) ReadAt(buf []byte, offset int64) (int, error) {
	n, err := f.File.ReadAt(buf, offset)
	f.owner.reads++
	if f.owner.reads == 1 {
		f.owner.afterRead()
	}
	return n, err
}

func TestNativeVerifiedWriteAfterSourceMutation(t *testing.T) {
	for _, method := range []config.CopyRangeMethod{
		config.CopyRangeMethodStandard, config.CopyRangeMethodIoctl,
		config.CopyRangeMethodCopyFileRange, config.CopyRangeMethodSendFile,
		config.CopyRangeMethodDuplicateExtents, config.CopyRangeMethodAllWithFallback,
	} {
		t.Run(method.String(), func(t *testing.T) {
			_, f := setupSendReceiveFolder(t)
			f.CopyRangeMethod = method
			source := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
			payload := []byte("verified source")
			changed := []byte("modified source")
			writeFile(t, source, "source", payload)
			hash := sha256.Sum256(payload)
			block := protocol.BlockInfo{Size: len(payload), Hash: hash[:]}
			file := protocol.FileInfo{Name: "target", Size: int64(len(payload)), Blocks: []protocol.BlockInfo{block}}
			s := newSharedPullerState(file, f.mtimefs, f.ID, fs.TempName(file.Name), file.Blocks, nil, true, false, protocol.FileInfo{}, false, false)
			s.startProducer()
			defer cleanupSharedPullerState(s)
			state := copyBlocksState{sharedPullerState: s, blocks: file.Blocks}
			mutator := &nativeSourceMutationFS{Filesystem: source, afterRead: func() {
				fd, err := source.OpenFile("source", fs.OptReadWrite, 0)
				must(t, err)
				must(t, writeExactAt(fd, changed, 0))
				must(t, fd.Close())
			}}
			buf := make([]byte, len(payload))
			result := f.copyBlockFromFile(t.Context(), "source", 0, state, mutator, block, func() []byte { return buf })
			if !result.ok || mutator.reads != 1 || !s.acceptCopyResult(block, result) || !s.releaseProducer() {
				t.Fatalf("copy result=%+v reads=%d failure=%v", result, mutator.reads, s.failed())
			}
			if ok, err := s.finalClose(); !ok || err != nil {
				t.Fatalf("close=%t error=%v", ok, err)
			}
			for _, tc := range []struct {
				ffs  fs.Filesystem
				path string
				want []byte
			}{
				{source, "source", changed},
				{f.mtimefs, s.tempName, payload},
			} {
				fd, err := tc.ffs.Open(tc.path)
				must(t, err)
				got, err := io.ReadAll(fd)
				must(t, errors.Join(err, fd.Close()))
				if !bytes.Equal(got, tc.want) {
					t.Fatalf("wrong contents at %s", tc.path)
				}
			}
		})
	}
}

type encryptedRevertRemoveFaultFS struct {
	fs.Filesystem
	path string
	err  error
}

func (f *encryptedRevertRemoveFaultFS) Remove(name string) error {
	if name == f.path {
		return f.err
	}
	return f.Filesystem.Remove(name)
}

func TestEncryptedRevertFailedRemoveKeepsIndex(t *testing.T) {
	_, f := setupSendReceiveFolder(t)
	const name = "unexpected"
	payload := []byte("unexpected data")
	hash := sha256.Sum256(payload)
	writeFile(t, f.mtimefs, name, payload)
	file := protocol.FileInfo{
		Name: name, Size: int64(len(payload)), RawBlockSize: protocol.MinBlockSize,
		Blocks:     []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}},
		LocalFlags: protocol.FlagLocalReceiveOnly,
	}
	must(t, f.db.Update(f.folderID, protocol.LocalDeviceID, []protocol.FileInfo{file}))
	original := f.mtimefs
	f.mtimefs = &encryptedRevertRemoveFaultFS{Filesystem: original, path: name, err: errors.New("injected removal error")}
	defer func() { f.mtimefs = original }()
	f.Type = config.FolderTypeReceiveEncrypted
	encrypted := &receiveEncryptedFolder{sendReceiveFolder: f}
	must(t, encrypted.revert(t.Context()))
	if _, err := original.Lstat(name); err != nil {
		t.Fatal(err)
	}
	local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
	must(t, err)
	if !ok || local.IsDeleted() || !local.IsReceiveOnlyChanged() {
		t.Fatalf("failed removal corrupted index: %v", local)
	}
}

// A successful snapshot check is not an exclusion guarantee. Characterize
// the external writer boundary on the actual native filesystem without
// requiring a full reread of every production backup. The unsupported
// profile is reported explicitly, never as protection against such writes.
func TestNativeVerifiedWriteExternalMutationBoundary(t *testing.T) {
	ffs := fs.NewFilesystem(fs.FilesystemTypeBasic, t.TempDir())
	payload, changed := []byte("accepted block"), []byte("modified block")
	hash := sha256.Sum256(payload)
	file := protocol.FileInfo{
		Name: "target", Size: int64(len(payload)), RawBlockSize: protocol.MinBlockSize,
		Blocks: []protocol.BlockInfo{{Size: len(payload), Hash: hash[:]}},
	}
	s := newSharedPullerState(file, ffs, "test", fs.TempName(file.Name), file.Blocks, nil, true, false, protocol.FileInfo{}, false, true)
	s.checkTempObject = true
	s.startProducer()
	defer cleanupSharedPullerState(s)
	writer, err := s.tempFile()
	must(t, err)
	must(t, writeExactAt(writer, payload, 0))
	if !s.acceptCopy(file.Blocks[0], pullerNativeOther) || !s.releaseProducer() {
		t.Fatal("could not accept verified block")
	}
	if closed, err := s.finalClose(); !closed || err != nil {
		t.Fatalf("finalClose: %t, %v", closed, err)
	}
	if s.tempFinal == nil {
		t.Fatal("missing final snapshot")
	}
	before := s.tempFinal
	fd, err := ffs.OpenFile(s.tempName, fs.OptReadWrite, 0)
	must(t, err)
	must(t, writeExactAt(fd, changed, 0))
	must(t, fd.Sync())
	must(t, fd.Close())
	must(t, ffs.Chtimes(s.tempName, before.ModTime(), before.ModTime()))
	after, err := ffs.Lstat(s.tempName)
	must(t, err)
	if !ffs.SameFile(fs.PhysicalFileInfo(before), fs.PhysicalFileInfo(after)) ||
		before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		t.Fatal("fixture did not preserve physical identity, size and mtime")
	}
	must(t, equalContents(ffs, s.tempName, changed))
	if err := checkTempSnapshot(ffs, s.tempName, before); err == nil {
		t.Log("K3_EXTERNAL_WRITE_NOT_DETECTED: snapshot is not a content or exclusive ownership proof")
	} else {
		t.Logf("K3_EXTERNAL_WRITE_DETECTED: %v (not a proof of exclusion)", err)
	}
}
