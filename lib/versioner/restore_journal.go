// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
)

// The model stores this record in its existing durable KV store. All paths
// are bound to the configured versioner and exact object identities. Recovery
// runs under the same folder runner/I/O grant as the original operation.
type restoreObject struct {
	ID      string
	Size    int64
	ModTime time.Time
	Hash    [sha256.Size]byte
	Link    bool
}

type restoreRecord struct {
	Path        string
	Selected    string
	Temp        string
	Backup      string
	WorkingURI  string
	ArchiveURI  string
	WorkingFS   fs.FilesystemType
	ArchiveFS   fs.FilesystemType
	Version     time.Time
	ArchiveAt   time.Time
	Trash       bool
	Source      *restoreObject
	Prepared    *restoreObject
	Current     *restoreObject
	BackupID    string
	CopyID      string `json:",omitempty"`
	CopyPending bool   `json:",omitempty"`
}

type restoreJournal struct {
	ctx    context.Context
	save   func([]byte) error
	record *restoreRecord
	saved  bool
}

func restoreSnapshot(ctx context.Context, filesystem fs.Filesystem, name string) (*restoreObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := osutil.TraversesSymlink(filesystem, filepath.Dir(name)); err != nil {
		return nil, err
	}
	info, err := filesystem.Lstat(name)
	if fs.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsRegular() && !info.IsSymlink() {
		return nil, errors.New("unsupported restore object type")
	}
	id, err := fs.InstallObjectIdentity(filesystem, name, info)
	if err != nil {
		return nil, err
	}
	out := &restoreObject{ID: id, Size: info.Size(), ModTime: info.ModTime(), Link: info.IsSymlink()}
	if out.Link {
		link, err := filesystem.ReadSymlink(name)
		if err != nil {
			return nil, err
		}
		out.Hash = sha256.Sum256([]byte(link))
	} else {
		fd, err := filesystem.Open(name)
		if err != nil {
			return nil, err
		}
		h := sha256.New()
		buf := make([]byte, 128<<10)
		var total int64
		readErr := func() error {
			before, err := fd.Stat()
			if err != nil {
				return err
			}
			if !filesystem.SameFile(fs.PhysicalFileInfo(info), fs.PhysicalFileInfo(before)) {
				return errors.New("restore source handle changed")
			}
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				n, err := fd.Read(buf)
				total += int64(n)
				if total > info.Size() {
					return errors.New("restore source grew while hashing")
				}
				h.Write(buf[:n])
				if err == io.EOF {
					break
				}
				if err != nil {
					return err
				}
				if n == 0 {
					return io.ErrNoProgress
				}
			}
			after, err := fd.Stat()
			if err != nil {
				return err
			}
			if total != info.Size() || after.Size() != info.Size() ||
				!after.ModTime().Equal(info.ModTime()) ||
				!filesystem.SameFile(fs.PhysicalFileInfo(info), fs.PhysicalFileInfo(after)) {
				return errors.New("restore source changed while hashing")
			}
			return nil
		}()
		if err := errors.Join(readErr, fd.Close()); err != nil {
			return nil, err
		}
		copy(out.Hash[:], h.Sum(nil))
	}
	after, err := filesystem.Lstat(name)
	if err != nil {
		return nil, err
	}
	actual, err := fs.InstallObjectIdentity(filesystem, name, after)
	if err != nil {
		return nil, err
	}
	if actual != id || after.Size() != out.Size || !after.ModTime().Equal(out.ModTime) {
		return nil, errors.New("restore path changed while hashing")
	}
	return out, nil
}

func sameRestoreObject(a, b *restoreObject, identity string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.ID == identity && a.Size == b.Size && a.Link == b.Link &&
		a.Hash == b.Hash && a.ModTime.Equal(b.ModTime)
}

func (j *restoreJournal) persist() error {
	data, err := json.Marshal(j.record)
	if err != nil {
		return err
	}
	// A failed durable write may have committed. Stop further mutations.
	j.saved = true
	if err := j.save(data); err != nil {
		return err
	}
	return nil
}

// Record the exclusively opened temporary object before copying bytes.
// Until prepare replaces this record, recovery may only remove that exact
// temporary object; the working and selected archive paths were untouched.
func (j *restoreJournal) copyCreated(src, dst fs.Filesystem, path, selected, temp string, version time.Time, trash bool, opened fs.FileInfo) error {
	id, err := fs.InstallObjectIdentity(dst, temp, opened)
	if err != nil {
		return err
	}
	j.record = &restoreRecord{
		Path: path, Selected: selected, Temp: temp,
		WorkingURI: dst.URI(), ArchiveURI: src.URI(), WorkingFS: dst.Type(), ArchiveFS: src.Type(),
		Version: version, Trash: trash, CopyID: id, CopyPending: true,
	}
	return j.persist()
}

func (j *restoreJournal) prepare(src, dst fs.Filesystem, path, selected, temp, backup string, version, now time.Time, trash bool, source, prepared, current fs.FileInfo) error {
	r := &restoreRecord{
		Path: path, Selected: selected, Temp: temp, Backup: backup,
		WorkingURI: dst.URI(), ArchiveURI: src.URI(), WorkingFS: dst.Type(), ArchiveFS: src.Type(),
		Version: version, ArchiveAt: now, Trash: trash,
	}
	j.record = r
	var err error
	for _, entry := range []struct {
		filesystem fs.Filesystem
		path       string
		original   fs.FileInfo
		object     **restoreObject
	}{
		{src, selected, source, &r.Source},
		{dst, temp, prepared, &r.Prepared},
		{dst, path, current, &r.Current},
	} {
		*entry.object, err = restoreSnapshot(j.ctx, entry.filesystem, entry.path)
		if err != nil {
			return err
		}
		if entry.original == nil {
			if *entry.object != nil {
				return errors.New("restore object appeared during preparation")
			}
			continue
		}
		id, err := fs.InstallObjectIdentity(entry.filesystem, entry.path, entry.original)
		if err != nil {
			return err
		}
		if *entry.object == nil || (*entry.object).ID != id || (*entry.object).Size != entry.original.Size() {
			return errors.New("restore object changed during preparation")
		}
	}
	if r.Source == nil || r.Prepared == nil || r.Source.Link || r.Prepared.Link ||
		r.Source.Size != r.Prepared.Size || r.Source.Hash != r.Prepared.Hash ||
		!r.Source.ModTime.Equal(r.Prepared.ModTime) {
		return errors.New("prepared restore copy differs from requested version")
	}
	if backup != "" {
		backupFS := src
		if r.Current != nil && r.Current.Link {
			backupFS = dst
		}
		if _, err := backupFS.Lstat(backup); !fs.IsNotExist(err) {
			if err != nil {
				return err
			}
			return errFileAlreadyExists
		}
	}
	return j.persist()
}

func (j *restoreJournal) sealBackup(src, dst fs.Filesystem) error {
	r := j.record
	if r.Current == nil {
		return nil
	}
	backupFS := src
	if r.Current.Link {
		backupFS = dst
	}
	object, err := restoreSnapshot(j.ctx, backupFS, r.Backup)
	if err != nil {
		return err
	}
	if object == nil || !sameRestoreObject(object, r.Current, object.ID) {
		return errors.New("restore backup contents unconfirmed")
	}
	r.BackupID = object.ID
	return j.persist()
}

func builtinRestoreFS(v Versioner) (fs.CopyRangeMethod, fs.Filesystem, fs.Filesystem, fileTagger, bool) {
	switch v := v.(type) {
	case *versionerWithErrorContext:
		return builtinRestoreFS(v.Versioner)
	case simple:
		return v.copyRangeMethod, v.versionsFs, v.folderFs, TagFilename, true
	case *staggered:
		return v.copyRangeMethod, v.versionsFs, v.folderFs, TagFilename, true
	case *trashcan:
		return v.copyRangeMethod, v.versionsFs, v.folderFs, func(name, _ string) string { return name }, true
	default:
		return 0, nil, nil, nil, false
	}
}

// RestoreWithJournal uses the normal restore implementation with durable
// preparation and backup receipts. Pending reports whether the caller must
// stop further folder mutations until reconciliation. External versioners
// retain their existing contract and are outside this recovery profile.
func RestoreWithJournal(ctx context.Context, v Versioner, path string, version time.Time, save func([]byte) error, clear func() error) (pending bool, err error) {
	method, src, dst, tagger, supported := builtinRestoreFS(v)
	if !supported {
		return false, v.Restore(path, version)
	}
	j := &restoreJournal{ctx: ctx, save: save}
	err = restoreFile(method, src, dst, path, version, tagger, j)
	if err != nil {
		return j.saved, err
	}
	if j.saved {
		if err := clear(); err != nil {
			return true, err
		}
	}
	return false, nil
}

// RecoverRestore proves a rollback or completes the exact prepared restore.
// Never remove a substituted file, guess an archive by time, or overwrite
// a third object. Incomplete cross-volume copies without a sealed ID are
// deliberately ambiguous.
func RecoverRestore(ctx context.Context, v Versioner, path string, data []byte, committed ...func() error) error {
	confirm := func() error {
		for _, fn := range committed {
			if err := fn(); err != nil {
				return err
			}
		}
		return nil
	}
	_, src, dst, tagger, supported := builtinRestoreFS(v)
	if !supported {
		return errors.New("restore journal requires its original built-in versioner")
	}
	var r restoreRecord
	if err := json.Unmarshal(data, &r); err != nil {
		return err
	}
	if r.Path != path || r.Temp != fs.TempName(path+".restore") ||
		r.WorkingURI != dst.URI() || r.ArchiveURI != src.URI() || r.WorkingFS != dst.Type() || r.ArchiveFS != src.Type() {
		return errors.New("invalid restore journal or changed versioner")
	}
	tagged := tagger(path, r.Version.In(time.Local).Format(TimeFormat))
	if r.Trash != (tagged == path) || (r.Selected != tagged && r.Selected != path) {
		return errors.New("invalid selected restore path")
	}
	if r.CopyPending {
		if r.CopyID == "" || r.Prepared != nil || r.Backup != "" || r.BackupID != "" {
			return errors.New("invalid incomplete restore copy record")
		}
		if err := osutil.TraversesSymlink(dst, filepath.Dir(r.Temp)); err != nil {
			return err
		}
		info, err := dst.Lstat(r.Temp)
		if fs.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		id, err := fs.InstallObjectIdentity(dst, r.Temp, info)
		if err != nil {
			return err
		}
		if !info.IsRegular() || id != r.CopyID {
			return errors.New("unrelated incomplete restore temporary retained")
		}
		return dst.Remove(r.Temp)
	}
	if r.Source == nil || r.Prepared == nil || r.Source.ID == "" || r.Prepared.ID == "" ||
		r.Source.Link || r.Prepared.Link || r.Source.Hash != r.Prepared.Hash || r.Source.Size != r.Prepared.Size {
		return errors.New("invalid prepared restore record")
	}
	backupFS := src
	expectedBackup := ""
	if r.Current != nil {
		if r.Current.ID == "" {
			return errors.New("missing old restore identity")
		}
		switch {
		case r.Current.Link:
			expectedBackup = fs.TempName(path + ".restore-link")
			backupFS = dst
		case r.Trash:
			expectedBackup = fs.TempName(path)
		default:
			expectedBackup = tagger(path, r.ArchiveAt.In(time.Local).Format(TimeFormat))
		}
	}
	if r.Backup != expectedBackup || r.Backup != "" && r.Backup == r.Selected && (r.Current == nil || !r.Current.Link) {
		return errors.New("invalid restore backup path")
	}
	read := func(filesystem fs.Filesystem, name string) (*restoreObject, error) {
		if name == "" {
			return nil, nil
		}
		return restoreSnapshot(ctx, filesystem, name)
	}
	working, err := read(dst, path)
	if err != nil {
		return err
	}
	selected, err := read(src, r.Selected)
	if err != nil {
		return err
	}
	temp, err := read(dst, r.Temp)
	if err != nil {
		return err
	}
	backup, err := read(backupFS, r.Backup)
	if err != nil {
		return err
	}
	oldID := ""
	if r.Current != nil {
		oldID = r.Current.ID
	}
	backupID := r.BackupID
	if backupID == "" {
		backupID = oldID
	}
	selectedOK := sameRestoreObject(selected, r.Source, r.Source.ID)
	tempOK := sameRestoreObject(temp, r.Prepared, r.Prepared.ID)
	oldOK := sameRestoreObject(working, r.Current, oldID)
	backupOK := sameRestoreObject(backup, r.Current, backupID)
	installedOK := sameRestoreObject(working, r.Prepared, r.Prepared.ID)
	// No destructive step or verified rollback. A known temporary copy
	// may be removed; an unrelated object must be retained.
	if oldOK && selectedOK && backup == nil {
		if temp == nil {
			return nil
		}
		if !tempOK {
			return errors.New("ambiguous restore temporary retained")
		}
		return dst.Remove(r.Temp)
	}
	if working == nil && selectedOK && tempOK && backupOK {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := dst.Lstat(path); !fs.IsNotExist(err) {
			return errors.New("restore destination no longer absent")
		}
		if err := dst.Rename(r.Temp, path); err != nil {
			return err
		}
		working, err = read(dst, path)
		if err != nil {
			return err
		}
		installedOK = sameRestoreObject(working, r.Prepared, r.Prepared.ID)
		temp, err = read(dst, r.Temp)
		if err != nil {
			return err
		}
	}
	if !installedOK || temp != nil {
		return errors.New("ambiguous restore installation; retained journal and copies")
	}
	// The exact restored object is now installed. Consume only the exact
	// selected archive and only after proving the previous working copy.
	if r.Trash && r.Current != nil && !r.Current.Link {
		if backup == nil && sameRestoreObject(selected, r.Current, backupID) {
			return confirm() // trashcan swap already completed
		}
		if !selectedOK || !backupOK {
			return errors.New("ambiguous trashcan restore; retained journal and copies")
		}
		if err := src.Rename(r.Backup, r.Selected); err != nil {
			return err
		}
		return confirm()
	}
	if r.Current != nil && !r.Current.Link && !backupOK {
		return errors.New("restore old version is unconfirmed")
	}
	if r.Current != nil && r.Current.Link && backup != nil && !backupOK {
		return errors.New("restore link backup is unconfirmed")
	}
	if selected != nil {
		if !selectedOK || r.Current != nil && r.Current.Link && !backupOK {
			return errors.New("restore selected version is unconfirmed")
		}
		if err := src.Remove(r.Selected); err != nil {
			return fmt.Errorf("consuming restored version: %w", err)
		}
	}
	if r.Current != nil && r.Current.Link && backup != nil {
		if err := dst.Remove(r.Backup); err != nil {
			return err
		}
	}
	return confirm()
}
