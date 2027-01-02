// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/text/unicode/norm"
)

// ErrNFCNameConflict is deliberately not a not-exist or case-conflict error.
// An ambiguous name is not evidence of a deletion.
var ErrNFCNameConflict = errors.New("multiple physical names match the normalized name")
var errNFCUnsupported = errors.New("read-only normalization supports regular files in NFC directories only")

// NewNFCReadView projects composed leaf names for a send-only Basic filesystem.
// Callers must opt in; all mutating methods retain their original behavior and
// never translate an alias into a physical name. The scanner must not rename.
func NewNFCReadView(filesystem Filesystem) Filesystem {
	basic, ok := unwrapFilesystem[*BasicFilesystem](filesystem)
	if !ok || basic.junctionsAsDirs {
		return filesystem
	}
	return &nfcReadView{Filesystem: filesystem, basic: basic}
}

type nfcReadView struct {
	Filesystem
	basic *BasicFilesystem

	// A private, single-threaded directory snapshot is used only by Walk.
	// Independent reads and deletion checks never rely on an old snapshot.
	walking bool
	parent  string
	names   []string
	valid   bool
}

func (f *nfcReadView) underlying() (Filesystem, bool) {
	return f.Filesystem, true
}

// Limit this feature to composed names that actually have a distinct
// decomposition (including Cyrillic й/Й). Ordinary names stay on the
// normal fast path. Other forms are not projected in this narrow profile.
func nfcSendLeaf(name string) string {
	n := norm.NFC.String(name)
	if norm.NFD.String(n) == n {
		return name
	}
	return n
}

// Use the same directory-entry lookup principle as realCase, but compare
// canonical spellings without folding case, and never choose a collision.
func uniqueNFCSendName(names []string, key string) (string, error) {
	var match string
	for _, n := range names {
		if norm.NFC.String(n) != key {
			continue
		}
		if match != "" {
			return "", ErrNFCNameConflict
		}
		match = n
	}
	if match == "" {
		return "", ErrNotExist
	}
	return match, nil
}

// Enumerate through os.Root, and verify that no ancestor below the
// configured root is a symlink or a different object. This keeps the
// existing rooted open protection; the configured root itself may be a link.
func (f *nfcReadView) physicalNames(parent string) ([]string, error) {
	if f.walking && f.valid && f.parent == parent {
		return f.names, nil
	}
	if !norm.NFC.IsNormalString(parent) {
		return nil, errNFCUnsupported
	}
	if _, err := Canonicalize(parent); err != nil {
		return nil, err
	}
	var names []string
	err := f.basic.withOSRoot(func(root filesystemRoot) error {
		current := "."
		checked, err := root.Lstat(current)
		if err != nil {
			return err
		}
		if parent != "." {
			for _, part := range PathComponents(parent) {
				current = filepath.Join(current, part)
				checked, err = root.Lstat(current)
				if err != nil {
					return err
				}
				if !checked.IsDir() || checked.Mode()&os.ModeSymlink != 0 {
					return errNFCUnsupported
				}
			}
		}
		fd, err := root.OpenFile(parent, os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		defer fd.Close()
		actual, err := fd.Stat()
		if err != nil {
			return err
		}
		if !actual.IsDir() || !os.SameFile(checked, actual) {
			return errNFCUnsupported
		}
		names, err = fd.Readdirnames(-1)
		return err
	})
	if err != nil {
		return nil, err
	}
	if f.walking {
		f.parent, f.names, f.valid = parent, names, true
	}
	return names, nil
}

func (f *nfcReadView) resolve(name string) (string, error) {
	name, err := Canonicalize(name)
	if err != nil {
		return "", err
	}
	if name == "." {
		return name, nil
	}
	parent, leaf := filepath.Dir(name), filepath.Base(name)
	if !norm.NFC.IsNormalString(parent) {
		return "", errNFCUnsupported
	}
	key := nfcSendLeaf(leaf)
	if norm.NFD.String(key) == key {
		return name, nil
	}
	if !norm.NFC.IsNormalString(key) {
		return "", errNFCUnsupported
	}
	names, err := f.physicalNames(parent)
	if err != nil {
		// Inaccessible or replaced parent during lookup is not proof
		// that the leaf is gone, except confirmed missing parent.
		return "", err
	}
	raw, err := uniqueNFCSendName(names, key)
	if err != nil {
		// Preserve existing case-conflict behavior for names whose
		// canonical equivalents are absent.
		if IsNotExist(err) && key == leaf {
			if _, statErr := f.Filesystem.Lstat(name); statErr != nil {
				return "", statErr
			}
		}
		return "", err
	}
	path := filepath.Join(parent, raw)
	if raw != key {
		info, err := f.Filesystem.Lstat(path)
		if err != nil {
			return "", err
		}
		if !info.IsRegular() || info.IsSymlink() {
			return "", errNFCUnsupported
		}
	}
	return path, nil
}

func (f *nfcReadView) DirNames(name string) ([]string, error) {
	names, err := f.physicalNames(name)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(names))
	seen := make(map[string]struct{})
	for _, n := range names {
		key := nfcSendLeaf(n)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out, nil
}

func (f *nfcReadView) Walk(name string, walkFn WalkFunc) error {
	// Keep the underlying case check fresh and do not use the same
	// directory snapshot for subsequent reads, requests or deletions.
	InvalidateCaseCache(f.Filesystem)
	parent := filepath.Dir(name)
	if !norm.NFC.IsNormalString(parent) {
		return walkFn(name, nil, errNFCUnsupported)
	}
	if name != "." {
		name = filepath.Join(parent, nfcSendLeaf(filepath.Base(name)))
	}
	walk := &nfcReadView{Filesystem: f.Filesystem, basic: f.basic, walking: true}
	return NewWalkFilesystem(walk).Walk(name, walkFn)
}

func (f *nfcReadView) Lstat(name string) (FileInfo, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	return f.Filesystem.Lstat(raw)
}

func (f *nfcReadView) Stat(name string) (FileInfo, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	return f.Filesystem.Stat(raw)
}

func (f *nfcReadView) Open(name string) (File, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	return f.Filesystem.Open(raw)
}

func (f *nfcReadView) PlatformData(name string, ownership, xattrs bool, filter XattrFilter) (protocol.PlatformData, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return protocol.PlatformData{}, err
	}
	return f.Filesystem.PlatformData(raw, ownership, xattrs, filter)
}

func (f *nfcReadView) GetXattr(name string, filter XattrFilter) ([]protocol.Xattr, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return nil, err
	}
	return f.Filesystem.GetXattr(raw, filter)
}

// Preserve names that do not need projection, and prevent translating
// a normalized name into a link. Any underlying operation stays rooted.
func (f *nfcReadView) ReadSymlink(name string) (string, error) {
	raw, err := f.resolve(name)
	if err != nil {
		return "", err
	}
	if raw != name && norm.NFC.String(raw) == name {
		return "", errNFCUnsupported
	}
	return f.Filesystem.ReadSymlink(raw)
}
