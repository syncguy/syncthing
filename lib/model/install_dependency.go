// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

// Only an explicitly deleted descendant with independently verified bytes
// equal to the prepared target may be consumed to break this cycle. The
// parent installation journal contains every allowed child and its identity.
type installDependentChild struct {
	Basis   protocol.FileInfo
	Deleted protocol.FileInfo
	ID      string
}

func (f *folder) isInstallDescendant(name, parent string) bool {
	name, parent = osutil.NativeFilename(name), osutil.NativeFilename(parent)
	if !f.CaseSensitiveFS {
		name, parent = strings.ToLower(name), strings.ToLower(parent)
	}
	return fs.IsParent(name, parent)
}

// This dry run is only used after the ordinary finisher has synchronized and
// closed the complete target. Do not remove an unrelated, ignored, temporary,
// locally changed or unindexed object to resolve the dependency.
func (f *sendReceiveFolder) planDirectoryDependencies(ctx context.Context, target, basis protocol.FileInfo, temp string, scanChan chan<- string) ([]installDependentChild, error) {
	if f.IgnoreDelete || f.DisableFsync || f.Type == config.FolderTypeReceiveEncrypted || f.Versioning.Type == "external" ||
		!basis.IsDirectory() || basis.IsInvalid() || basis.IsDeleted() {
		return nil, errors.New("directory dependency is not eligible for durable replacement")
	}
	if err := checkPullGeneration(ctx, f.db, f.folderID, target, basis, true); err != nil {
		return nil, err
	}
	if _, err := f.verifyRenameContent(ctx, temp, target); err != nil {
		return nil, fmt.Errorf("directory dependency temporary unconfirmed: %w", err)
	}
	var children []installDependentChild
	matched := false
	err := f.mtimefs.Walk(target.Name, func(name string, info fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if name == target.Name {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !f.isInstallDescendant(name, target.Name) || f.ignores.Match(name).IsIgnored() || fs.IsTemporary(name) {
			return errDirNotEmpty
		}
		local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		if err != nil {
			return err
		}
		if !ok || local.IsDeleted() || local.IsInvalid() || local.IsReceiveOnlyChanged() {
			return errDirNotEmpty
		}
		deleted, ok, err := f.db.GetGlobalFile(f.folderID, name)
		if err != nil {
			return err
		}
		if !ok || !deleted.IsDeleted() || deleted.IsInvalid() || deleted.Type != local.Type || deleted.InConflictWith(local) {
			return errDirNotEmpty
		}
		if err := f.scanIfItemChanged(name, info, local, true, true, scanChan); err != nil {
			return err
		}
		if info.IsDir() && local.IsDirectory() {
			// Empty directories are removed deepest first, after their
			// recorded contents. No recursive removal is ever used.
		} else if info.IsRegular() && local.Type == protocol.FileInfoTypeFile && local.BlocksEqual(target) {
			if _, err := f.verifyRenameContent(ctx, name, target); err != nil {
				if errors.Is(err, errModified) {
					f.ScheduleForceRescan(local)
				}
				return err
			}
			matched = true
		} else {
			return errDirNotEmpty
		}
		id, err := fs.InstallObjectIdentity(f.mtimefs, name, info)
		if err != nil {
			return err
		}
		children = append(children, installDependentChild{Basis: local, Deleted: deleted, ID: id})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !matched {
		return nil, errDirNotEmpty
	}
	slices.SortFunc(children, func(a, b installDependentChild) int {
		ad, bd := strings.Count(a.Basis.Name, string(fs.PathSeparator)), strings.Count(b.Basis.Name, string(fs.PathSeparator))
		if ad != bd {
			return bd - ad
		}
		return strings.Compare(a.Basis.Name, b.Basis.Name)
	})
	if err := checkPullGeneration(ctx, f.db, f.folderID, target, basis, true); err != nil {
		return nil, err
	}
	return children, nil
}

// The caller holds the folder I/O grant. Revalidate the complete target and
// every surviving descendant before destructive work, then publish child
// tombstones before the parent installation. Recovery can replay each step
// without manufacturing a deletion for an unrecorded path.
func (f *folder) removeDirectoryDependencies(ctx context.Context, intent installIntent, emit func(protocol.FileInfo) error) error {
	t, target := intent.Transition, intent.Target
	if t == nil || len(t.Children) == 0 || !intent.Basis.IsDirectory() || f.IgnoreDelete ||
		f.Type == config.FolderTypeReceiveEncrypted || f.Versioning.Type == "external" {
		return errors.New("invalid directory dependency intent")
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(target.Name)); err != nil {
		return err
	}
	parent, parentErr := f.mtimefs.Lstat(target.Name)
	hasDir := parentErr == nil && parent.IsDir()
	if parentErr != nil && !fs.IsNotExist(parentErr) {
		return parentErr
	}
	preparedName := intent.Temp
	if hasDir {
		if err := f.checkInstallObject(target.Name, t.BasisID); err != nil {
			return err
		}
	} else if parentErr == nil {
		preparedName = target.Name
	}
	if err := f.checkInstallObject(preparedName, t.TempID); err != nil {
		return err
	}
	prepared, err := verifyCaseRenameContent(ctx, f.ID, f.mtimefs, preparedName, target)
	if err != nil {
		return fmt.Errorf("directory dependency target unconfirmed: %w", err)
	}
	planned := make(map[string]installDependentChild, len(t.Children))
	for _, child := range t.Children {
		name := child.Basis.Name
		if !f.isInstallDescendant(name, target.Name) || child.Deleted.Name != name ||
			!child.Deleted.IsDeleted() || child.Deleted.IsInvalid() || child.ID == "" ||
			child.Basis.IsDeleted() || child.Basis.IsInvalid() || child.Deleted.Type != child.Basis.Type {
			return errors.New("invalid dependent child record")
		}
		if _, ok := planned[name]; ok {
			return errors.New("duplicate dependent child record")
		}
		if !child.Basis.IsDirectory() && (child.Basis.Type != protocol.FileInfoTypeFile || !child.Basis.BlocksEqual(target)) {
			return errors.New("dependent child is not identical to prepared target")
		}
		planned[name] = child
	}
	if hasDir {
		if err := f.mtimefs.Walk(target.Name, func(name string, info fs.FileInfo, err error) error {
			if err != nil || name == target.Name {
				return err
			}
			child, ok := planned[name]
			if !ok || f.ignores.Match(name).IsIgnored() || fs.IsTemporary(name) {
				return errors.New("unrecorded descendant retained during directory replacement")
			}
			if info.IsDir() != child.Basis.IsDirectory() || (!info.IsDir() && !info.IsRegular()) {
				return errors.New("dependent child type changed")
			}
			return f.checkInstallObject(name, child.ID)
		}); err != nil {
			return err
		}
	}
	for _, child := range t.Children {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := child.Basis.Name
		local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("dependent child index missing")
		}
		done := sameInstallGeneration(local, child.Deleted)
		if !done && !sameInstallGeneration(local, child.Basis) {
			return errors.New("dependent child index generation changed")
		}
		absent := !hasDir
		var info fs.FileInfo
		if hasDir {
			if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(name)); err != nil {
				if !deletionPathAbsent(err) {
					return err
				}
				// A missing recorded ancestor is safe. A substituted
				// symlink or file was rejected by the preceding walk.
				absent = true
			} else {
				info, err = f.mtimefs.Lstat(name)
				if err != nil && !fs.IsNotExist(err) {
					return err
				}
				absent = fs.IsNotExist(err)
			}
		}
		if done {
			if !absent {
				return errors.New("dependent child reappeared after index deletion")
			}
			continue
		}
		if !absent {
			global, ok, err := f.db.GetGlobalFile(f.folderID, name)
			if err != nil {
				return err
			}
			if !ok || !sameInstallGeneration(global, child.Deleted) {
				return errors.New("dependent child deletion no longer authorized")
			}
			if err := f.checkInstallObject(name, child.ID); err != nil {
				return err
			}
			if !child.Basis.IsDirectory() {
				info, err = verifyCaseRenameContent(ctx, f.ID, f.mtimefs, name, target)
				if err != nil {
					return err
				}
			}
			if err := checkTempSnapshot(f.mtimefs, preparedName, prepared); err != nil {
				return err
			}
			if err := f.checkInstallObject(name, child.ID); err != nil {
				return err
			}
			if !child.Basis.IsDirectory() {
				if err := checkTempSnapshot(f.mtimefs, name, info); err != nil {
					return err
				}
			}
			remove := f.mtimefs.Remove
			if !child.Basis.IsDirectory() && f.versioner != nil {
				remove = f.versioner.Archive
			}
			if err := inWritableDir(remove, f.mtimefs, name, f.IgnorePerms); err != nil {
				return err
			}
			if _, err := f.mtimefs.Lstat(name); !fs.IsNotExist(err) {
				return errors.New("dependent child removal not confirmed")
			}
		}
		if err := emit(child.Deleted); err != nil {
			return err
		}
	}
	return nil
}

func (f *folder) staleUntouchedDirectoryPlan(ctx context.Context, intent installIntent) (bool, error) {
	t := intent.Transition
	if t == nil || len(t.Children) == 0 {
		return false, nil
	}
	stale := false
	global, ok, err := f.db.GetGlobalFile(f.folderID, intent.Target.Name)
	if err != nil {
		return false, err
	}
	stale = !ok || !sameInstallGeneration(global, intent.Target)
	for _, child := range t.Children {
		global, ok, err := f.db.GetGlobalFile(f.folderID, child.Basis.Name)
		if err != nil {
			return false, err
		}
		if !ok || !sameInstallGeneration(global, child.Deleted) {
			stale = true
		}
	}
	if !stale {
		return false, nil
	}
	parent, err := f.mtimefs.Lstat(intent.Target.Name)
	if fs.IsNotExist(err) || err == nil && !parent.IsDir() {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := f.checkInstallObject(intent.Target.Name, t.BasisID); err != nil {
		return false, err
	}
	if err := f.checkInstallObject(intent.Temp, t.TempID); err != nil {
		return false, err
	}
	planned := make(map[string]installDependentChild, len(t.Children))
	for _, child := range t.Children {
		name := child.Basis.Name
		if !f.isInstallDescendant(name, intent.Target.Name) || child.ID == "" {
			return false, errors.New("invalid stale directory dependency")
		}
		if _, duplicate := planned[name]; duplicate {
			return false, errors.New("duplicate stale directory dependency")
		}
		planned[name] = child
	}
	seen := 0
	err = f.mtimefs.Walk(intent.Target.Name, func(name string, info fs.FileInfo, err error) error {
		if err != nil || name == intent.Target.Name {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		child, ok := planned[name]
		if !ok || info.IsDir() != child.Basis.IsDirectory() || !info.IsDir() && !info.IsRegular() {
			return errors.New("unconfirmed descendant in stale directory plan")
		}
		if err := f.checkInstallObject(name, child.ID); err != nil {
			return err
		}
		local, ok, err := f.db.GetDeviceFile(f.folderID, protocol.LocalDeviceID, name)
		if err != nil {
			return err
		}
		if !ok || !sameInstallGeneration(local, child.Basis) {
			return errors.New("stale directory plan local generation changed")
		}
		seen++
		return nil
	})
	if err != nil {
		return false, err
	}
	// Missing descendants indicate a partial destructive step, not a
	// safely abortable plan. Leave the existing recovery barrier in place.
	return seen == len(planned), nil
}
