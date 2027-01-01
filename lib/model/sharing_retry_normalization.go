// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"path/filepath"
	"time"

	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/scanner"
)

// The database keys use NFC; the path that failed to scan can have a
// different on-disk spelling. Keep the canonical key (and descendants if
// it was a directory) out of both deletion mechanisms for this scan.
// Do not protect the entire folder based on an error naming its root.
func (b *scanBatch) protectDeletionPath(path string) {
	path = canonicalDeletionName(path)
	if path == "" {
		return
	}
	if b.protectedNames == nil {
		b.protectedNames = make(map[string]struct{})
	}
	b.protectedNames[path] = struct{}{}
}

func canonicalDeletionName(path string) string {
	path, err := fs.Canonicalize(filepath.FromSlash(osutil.NormalizedFilename(path)))
	if err != nil || path == "." || filepath.IsAbs(path) || filepath.VolumeName(path) != "" {
		return ""
	}
	return path
}

func (b *scanBatch) deletionProtected(path string) bool {
	if len(b.protectedNames) == 0 {
		return false
	}
	for path = canonicalDeletionName(path); path != "" && path != "."; path = filepath.Dir(path) {
		if _, ok := b.protectedNames[path]; ok {
			return true
		}
	}
	return false
}

type normalizationAliasDecision struct {
	prefix string // canonical name or first uncertain component; empty means no alias evidence
	raw    string // exact spelling of matching directory entry or inaccessible path
	err    error  // actual error at raw (if any)
}

// Inspect the first missing component of a canonical index path. This is a
// read-only check, not a normalization/rename operation. Do not descend into
// a differently spelled directory or follow a symlink. A directory listing
// can prove that an NFC-equivalent spelling was present even if Lstat fails
// to open that spelling with ERROR_SHARING_VIOLATION.
//
// All checks use the configured filesystem's normal rooted metadata and
// directory listing APIs (including case-conflict handling). As elsewhere
// in the scanner, observation and subsequent index update are not atomic
// against external namespace mutations.
func inspectNormalizationAlias(ffs fs.Filesystem, path string) normalizationAliasDecision {
	path = canonicalDeletionName(path)
	if path == "" {
		return normalizationAliasDecision{}
	}

	parent := "."
	for _, part := range fs.PathComponents(path) {
		current := filepath.Join(parent, part)
		info, err := ffs.Lstat(current)
		switch {
		case err == nil:
			if current == path {
				// It appeared again after the deletion check.
				return normalizationAliasDecision{prefix: current}
			}
			if !info.IsDir() || info.IsSymlink() {
				return normalizationAliasDecision{}
			}
			parent = current
			continue
		case fs.IsErrCaseConflict(err):
			// The existing case-only rename semantics remain unchanged.
			return normalizationAliasDecision{}
		case !fs.IsNotExist(err):
			// Inaccessibility is not evidence of absence. No directory
			// listing or traversal through this component.
			return normalizationAliasDecision{prefix: current, raw: current, err: err}
		}

		// Recheck the path to the containing directory immediately
		// before listing it. Avoid a new traversal through a symlink
		// or non-directory, including one replacing a previous parent.
		switch err := osutil.TraversesSymlink(ffs, parent); err.(type) {
		case *osutil.TraversesSymlinkError, *osutil.NotADirectoryError:
			return normalizationAliasDecision{}
		case nil:
		default:
			return normalizationAliasDecision{prefix: current, raw: parent, err: err}
		}

		names, err := ffs.DirNames(parent)
		if err != nil {
			// Cannot establish the absence of an equivalent spelling.
			// Defer only this candidate (or its canonical prefix), not
			// deletion throughout the folder.
			return normalizationAliasDecision{prefix: current, raw: parent, err: err}
		}
		for _, raw := range names {
			if osutil.NormalizedFilename(raw) != osutil.NormalizedFilename(part) {
				continue
			}
			// The exact name may also have reappeared since Lstat. Do
			// not choose between ambiguous NFC-equivalent spellings.
			rawName := filepath.Join(parent, raw)
			_, err := ffs.Lstat(rawName)
			return normalizationAliasDecision{prefix: current, raw: rawName, err: err}
		}
		// No exact or canonically equivalent child in the inspected
		// parent: this is a genuine missing component as observed.
		return normalizationAliasDecision{}
	}
	return normalizationAliasDecision{}
}

// This additional check is limited to potential Windows tombstones. In
// particular, the bulk full-scan deletion pass uses the already observed
// sharing errors, not a second directory walk for every removed file.
func (b *scanBatch) normalizationAliasBlocksDeletion(path string) bool {
	if !build.IsWindows {
		return false
	}
	if b.deletionProtected(path) {
		return true
	}
	d := inspectNormalizationAlias(b.f.fs, path)
	if d.prefix == "" {
		return false
	}
	b.protectDeletionPath(d.prefix)
	if scanner.IsSharingViolation(d.err) {
		// A rename candidate can be checked before the scanner reports
		// the actual sharing error. Record the real failure now; a
		// duplicate scanner error does not move the retry deadline.
		if b.sharingRetry != nil {
			b.sharingRetry.failure(d.raw)
		}
		b.f.sharingRetries.remember(d.raw, d.err, time.Now())
		b.f.newSharingScanError(d.raw, d.err)
	} else if d.raw != "" && d.err == nil && canonicalDeletionName(d.raw) != d.raw && b.f.AutoNormalize {
		// An existing retry for the canonical name can encounter an
		// already-unlocked alternative spelling after an external
		// rename. Carry that known retry into the full normalization
		// pass; don't create retry tickets for unrelated unlocked names.
		if ticket := b.f.sharingRetries.entries[canonicalDeletionName(path)]; ticket != nil {
			b.f.sharingRetries.remember(d.raw, errors.New(ticket.message), time.Now())
		}
	}
	return true
}

// A targeted scan of an absent canonical path may not have visited its raw
// spelling at all. Check this target only once before the database traversal;
// any protected prefix will also protect its indexed descendants.
func (b *scanBatch) protectMissingScanTarget(path string) {
	if !build.IsWindows {
		return
	}
	path = canonicalDeletionName(path)
	if path == "" || b.deletionProtected(path) {
		return
	}
	if osutil.IsDeleted(b.f.fs, path) {
		b.normalizationAliasBlocksDeletion(path)
	}
}
