// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/windows"

	"github.com/syncthing/syncthing/lib/fs"
)

// File information on an opened directory identifies the actual NTFS
// volume, including mounted directories, instead of guessing from a drive
// letter. Failure falls back to conservative shared capacity accounting.
func rollingVolumeKey(ffs fs.Filesystem, parent string) string {
	if ffs.Type() != fs.FilesystemTypeBasic {
		return ""
	}
	dir, err := os.Open(filepath.Join(ffs.URI(), parent))
	if err != nil {
		return ""
	}
	defer dir.Close()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(dir.Fd()), &info); err != nil {
		return ""
	}
	return strconv.FormatUint(uint64(info.VolumeSerialNumber), 16)
}
