// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import (
	"os"
	"time"
)

// filesystemRoot is the subset of os.Root used by BasicFilesystem.
type filesystemRoot interface {
	Chmod(string, os.FileMode) error
	Chtimes(string, time.Time, time.Time) error
	Lchown(string, int, int) error
	Lstat(string) (os.FileInfo, error)
	Mkdir(string, os.FileMode) error
	MkdirAll(string, os.FileMode) error
	OpenFile(string, int, os.FileMode) (*os.File, error)
	Readlink(string) (string, error)
	Remove(string) error
	RemoveAll(string) error
	Rename(string, string) error
	Symlink(string, string) error
}

// Each operation resolves the configured root independently. In particular,
// no idle or concurrently borrowed descriptor can refer to a previous
// directory after the configured path has been replaced. os.Root still
// confines the actual operation to the directory opened for that call.
// External mutations during an operation are not an atomic transaction.
func (f *BasicFilesystem) withOSRoot(fn func(filesystemRoot) error) error {
	root, err := os.OpenRoot(f.rootPath)
	if err != nil {
		return err
	}
	defer root.Close()
	return fn(root)
}
