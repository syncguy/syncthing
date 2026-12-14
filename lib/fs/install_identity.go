// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import (
	"errors"
	"fmt"
)

// InstallObjectIdentity identifies a directory, symlink or regular file
// for a durable installation intent. A native ID is not an exclusive
// lock or protection against inode reuse by a competing external writer.
func InstallObjectIdentity(filesystem Filesystem, name string, expected FileInfo) (string, error) {
	current, err := filesystem.Lstat(name)
	if err != nil {
		return "", err
	}
	current, expected = PhysicalFileInfo(current), PhysicalFileInfo(expected)
	if expected == nil || !filesystem.SameFile(expected, current) ||
		current.Mode()&ModeType != expected.Mode()&ModeType {
		return "", errors.New("filesystem object changed while identifying it")
	}
	if fake, ok := current.(*fakeFileInfo); ok && fake.identity != nil {
		// FakeFS exists only in this process; this ID is not a native
		// restart guarantee. Persistent tests use BasicFilesystem.
		return fmt.Sprintf("fake:%p", fake.identity), nil
	}
	if _, ok := current.(basicFileInfo); !ok {
		return "", errors.New("filesystem does not expose a native object identity")
	}
	id, err := nativeInstallObjectIdentity(filesystem, name, current)
	if err != nil {
		return "", err
	}
	after, err := filesystem.Lstat(name)
	if err != nil {
		return "", err
	}
	if !filesystem.SameFile(current, PhysicalFileInfo(after)) {
		return "", errors.New("filesystem object changed while identifying it")
	}
	return id, nil
}
