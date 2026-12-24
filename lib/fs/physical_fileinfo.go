// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import "os"

// NativeFileInfoFromHandle returns the operating system's identity information when
// available. For locking comparisons use info from File.Stat on an open
// handle, not a path Stat: on Windows the latter may resolve identity lazily
// by reopening the path. Virtual mtimes are irrelevant to physical identity.
func NativeFileInfoFromHandle(info FileInfo) (os.FileInfo, bool) {
	for {
		switch fi := info.(type) {
		case basicFileInfo:
			return fi.osFileInfo(), true
		case mtimeFileInfo:
			info = fi.FileInfo
		default:
			return nil, false
		}
	}
}
