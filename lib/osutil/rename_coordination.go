// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package osutil

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/fs"
)

// A single lease covers both file identities and their parent directories.
// Parent leases protect both absent destination names and temporary chmods.
// File identities additionally cover aliases (including hard links in
// different directories). The fake filesystem has a unique in-memory root;
// we conservatively reserve that whole root. Unknown identities require an
// exclusive lease that conflicts with every other lease.
//
// This coordinates calls through RenameOrCopy and Copy, not independent
// filesystem mutations by other callers or processes.
type renameEndpoint struct {
	parent, file os.FileInfo
	fakeRoot     string
	unknown      bool
}

type renameResources struct {
	src, dst renameEndpoint
}

func (r renameResources) unknown() bool {
	return r.src.unknown || r.dst.unknown
}

// Compare two snapshots of the same names. A missing leaf is represented
// by nil and remains protected by the known parent directory. A changed or
// unknown identity must never be used with a lease for the old objects.
func (r renameResources) same(other renameResources) bool {
	if r.unknown() || other.unknown() {
		return false
	}
	return r.src.same(other.src) && r.dst.same(other.dst)
}

func (e renameEndpoint) same(other renameEndpoint) bool {
	sameFile := func(a, b os.FileInfo) bool {
		if a == nil || b == nil {
			return a == nil && b == nil
		}
		return os.SameFile(a, b)
	}
	return e.fakeRoot == other.fakeRoot && sameFile(e.parent, other.parent) && sameFile(e.file, other.file)
}

func (r renameResources) conflicts(other renameResources) bool {
	if r.unknown() || other.unknown() {
		return true
	}
	for _, a := range []renameEndpoint{r.src, r.dst} {
		for _, b := range []renameEndpoint{other.src, other.dst} {
			if a.fakeRoot != "" && a.fakeRoot == b.fakeRoot {
				return true
			}
			for _, x := range []os.FileInfo{a.parent, a.file} {
				for _, y := range []os.FileInfo{b.parent, b.file} {
					if x != nil && y != nil && os.SameFile(x, y) {
						return true
					}
				}
			}
		}
	}
	return false
}

// Stat through an open handle so the identity comparison won't perform
// filesystem I/O while holding the coordinator mutex (notably on Windows).
func openPhysicalIdentity(filesystem fs.Filesystem, name string) (os.FileInfo, error) {
	fd, err := filesystem.OpenFile(name, fs.OptReadOnly|fs.OptFollow|fs.OptMetadata, 0)
	if err != nil {
		return nil, err
	}
	info, err := fd.Stat()
	closeErr := fd.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return nil, err
	}
	physical, ok := fs.NativeFileInfoFromHandle(info)
	if !ok || !os.SameFile(physical, physical) {
		return nil, fmt.Errorf("unknown file identity: %s", name)
	}
	return physical, nil
}

func collectRenameEndpoint(filesystem fs.Filesystem, name string) renameEndpoint {
	switch filesystem.Type() {
	case fs.FilesystemTypeFake:
		// Fake filesystems with the same URI share one root. They do not
		// share data across different URIs.
		root := filesystem.URI()
		return renameEndpoint{fakeRoot: root, unknown: root == ""}
	case fs.FilesystemTypeBasic:
		var result renameEndpoint
		parent, err := openPhysicalIdentity(filesystem, filepath.Dir(name))
		if err != nil || !parent.IsDir() {
			result.unknown = true
		} else {
			result.parent = parent
		}
		leaf, err := filesystem.Lstat(name)
		if fs.IsNotExist(err) {
			return result
		}
		// Do not open a FIFO, a symlink, a directory to be moved, etc. Such
		// operations use the global conservative fallback instead.
		if err != nil || !leaf.IsRegular() {
			result.unknown = true
			return result
		}
		result.file, err = openPhysicalIdentity(filesystem, name)
		if err != nil || !result.file.Mode().IsRegular() {
			result.unknown = true
			result.file = nil
		}
		return result
	default:
		return renameEndpoint{unknown: true}
	}
}

func collectRenameResources(src, dst fs.Filesystem, from, to string) renameResources {
	return renameResources{collectRenameEndpoint(src, from), collectRenameEndpoint(dst, to)}
}

// A lease is acquired atomically as a set: there is no ordering problem
// when two operations use the same objects in opposite directions. Only
// this small in-memory bookkeeping is global, never a filesystem call.
type renameCoordinator struct {
	mu               sync.Mutex
	changed          *sync.Cond
	active           map[*renameResources]struct{}
	exclusiveWaiters int
}

func newRenameCoordinator() *renameCoordinator {
	c := &renameCoordinator{active: make(map[*renameResources]struct{})}
	c.changed = sync.NewCond(&c.mu)
	return c
}

var renameCoordination = newRenameCoordinator()

func (c *renameCoordinator) release(r *renameResources) {
	c.mu.Lock()
	delete(c.active, r)
	c.changed.Broadcast()
	c.mu.Unlock()
}

func (c *renameCoordinator) exclusive(src, dst fs.Filesystem, from, to string) (renameResources, func()) {
	r := &renameResources{src: renameEndpoint{unknown: true}}
	c.mu.Lock()
	c.exclusiveWaiters++
	for len(c.active) != 0 {
		c.changed.Wait()
	}
	c.exclusiveWaiters--
	c.active[r] = struct{}{}
	c.mu.Unlock()
	// Once the exclusive lease is held we may take a fresh snapshot.
	return collectRenameResources(src, dst, from, to), func() { c.release(r) }
}

func (c *renameCoordinator) acquire(src, dst fs.Filesystem, from, to string) (renameResources, func()) {
	for {
		r := collectRenameResources(src, dst, from, to)
		if r.unknown() {
			// Only unknown identities require an exclusive lease. A
			// busy known-resource path must never turn into a barrier
			// for unrelated long copies merely because it retried.
			return c.exclusive(src, dst, from, to)
		}
		c.mu.Lock()
		if c.exclusiveWaiters != 0 {
			c.changed.Wait()
			c.mu.Unlock()
			continue
		}
		conflict := false
		for active := range c.active {
			if r.conflicts(*active) {
				conflict = true
				break
			}
		}
		if conflict {
			c.changed.Wait()
			c.mu.Unlock()
			// A preceding operation might have changed identities by
			// renaming one of the paths. Resolve again after waiting.
			continue
		}
		c.active[&r] = struct{}{}
		c.mu.Unlock()

		// The lease is provisional until a fresh snapshot confirms that
		// it covers the actual paths. A slow metadata probe is unaffected
		// by operations on independent resources. Related operations
		// cannot enter the provisional set before validation completes.
		// If a path has changed or become unknown, release and acquire
		// again; never mutate under a stale set.
		current := collectRenameResources(src, dst, from, to)
		if r.same(current) {
			return current, func() { c.release(&r) }
		}
		c.release(&r)
		if current.unknown() {
			return c.exclusive(src, dst, from, to)
		}
	}
}

func sameRenamePath(src, dst fs.Filesystem, from, to string) bool {
	if src.Type() != dst.Type() || src.URI() != dst.URI() {
		return false
	}
	from, to = filepath.Clean(from), filepath.Clean(to)
	if build.IsWindows {
		return strings.EqualFold(from, to)
	}
	if src.Type() == fs.FilesystemTypeFake {
		if uri, err := url.Parse(src.URI()); err == nil && uri.Query().Get("insens") == "true" {
			return strings.EqualFold(from, to)
		}
	}
	return from == to
}

// Prevent a destructive prepare/copy from treating aliases of one file as
// two independent files. Case-only renames within the same root retain the
// ordinary rename behavior; copying a file onto itself is never safe.
func validateRenameEndpoints(r renameResources, src, dst fs.Filesystem, from, to string, copying bool) error {
	if _, err := src.Lstat(from); err != nil {
		return err
	}
	samePath := sameRenamePath(src, dst, from, to)
	if samePath && !copying {
		return nil
	}
	samePhysicalFile := r.src.file != nil && r.dst.file != nil && os.SameFile(r.src.file, r.dst.file)
	if samePhysicalFile && !copying && src.Type() == dst.Type() && src.URI() == dst.URI() && strings.EqualFold(filepath.Clean(from), filepath.Clean(to)) {
		// Allow a native case-only rename on case-insensitive Unix volumes.
		return nil
	}
	if samePath || samePhysicalFile {
		return fmt.Errorf("source and destination refer to the same file: %s -> %s", from, to)
	}
	// A basic destination that exists but whose identity could not be
	// resolved must not be removed or truncated when an alias cannot be
	// ruled out. A nonexistent destination is covered by its parent.
	if src.Type() == fs.FilesystemTypeBasic && dst.Type() == fs.FilesystemTypeBasic && (r.src.file == nil || r.dst.file == nil) {
		if _, err := dst.Lstat(to); !fs.IsNotExist(err) {
			if err != nil {
				return err
			}
			return fmt.Errorf("cannot establish distinct file identities: %s -> %s", from, to)
		}
	}
	return nil
}
