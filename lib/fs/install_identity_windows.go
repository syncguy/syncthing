// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package fs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func nativeInstallObjectIdentity(filesystem Filesystem, name string, info FileInfo) (string, error) {
	root := filesystem.URI()
	if basic, ok := unwrapFilesystem[*BasicFilesystem](filesystem); ok {
		root = basic.rootPath
	} else {
		if !filepath.IsAbs(root) {
			return "", errors.New("missing native filesystem root")
		}
		root = longFilenameSupport(root)
	}
	path, err := rooted(name, root)
	if err != nil {
		return "", err
	}
	ptr, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return "", err
	}
	h, err := syscall.CreateFile(ptr, 0, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE, nil,
		syscall.OPEN_EXISTING, syscall.FILE_FLAG_BACKUP_SEMANTICS|syscall.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return "", err
	}
	fd := os.NewFile(uintptr(h), path)
	defer fd.Close()
	actual, err := fd.Stat()
	if err != nil {
		return "", err
	}
	expected, ok := info.(basicFileInfo)
	if !ok || !os.SameFile(expected.osFileInfo(), actual) {
		return "", errors.New("native install identity changed during open")
	}
	var data syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(h, &data); err != nil {
		return "", err
	}
	if info.IsDir() && data.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return "", errors.New("unsupported reparse directory replacement")
	}
	if data.FileIndexHigh == 0 && data.FileIndexLow == 0 {
		return "", errors.New("missing native filesystem file ID")
	}
	return fmt.Sprintf("windows:%x:%x:%x", data.VolumeSerialNumber, data.FileIndexHigh, data.FileIndexLow), nil
}
