// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type installFaultFS struct {
	fs.Filesystem
	from, to string
	fault    error
}

func (f *installFaultFS) Rename(from, to string) error {
	if from == f.from && to == f.to {
		return f.fault
	}
	return f.Filesystem.Rename(from, to)
}

func TestInstallReplacementRollback(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			name := "ordinary"
			if conflict {
				name = "conflict"
			}
			if fail {
				name += "/failure"
			} else {
				name += "/success"
			}
			t.Run(name, func(t *testing.T) {
				_, f := setupSendReceiveFolder(t)
				f.MaxConflicts = 5
				original := f.mtimefs
				oldData, newData := []byte("previous image"), []byte("updated image!")
				const target = "image"
				temp := fs.TempName(target)
				writeFile(t, original, target, oldData)
				info, err := original.Lstat(target)
				must(t, err)
				cur, err := scanner.CreateFileInfo(info, target, original, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
				must(t, err)
				cur.Version = protocol.Vector{}.Update(myID.Short())
				file := cur
				file.Size = int64(len(newData))
				file.Version = cur.Version.Update(device1.Short())
				if conflict {
					file.Version = protocol.Vector{}.Update(device1.Short())
				}
				writeFile(t, original, temp, newData)
				tempInfo, err := original.Lstat(temp)
				must(t, err)
				injected := errors.New("injected installation rename failure")
				if fail {
					f.mtimefs = &installFaultFS{Filesystem: original, from: temp, to: target, fault: injected}
				}
				defer func() { f.mtimefs = original }()
				updates := make(chan dbUpdateJob, 1)
				scans := make(chan string, 4)
				err = f.performFinishWithReceipt(file, cur, true, temp, updates, scans, nil, nil, tempInfo)
				if fail {
					if !errors.Is(err, injected) || len(updates) != 0 {
						t.Fatalf("failure=%v updates=%d", err, len(updates))
					}
				} else {
					must(t, err)
					if len(updates) != 1 {
						t.Fatal("missing index update")
					}
				}
				read := func(path string) []byte {
					fd, err := original.Open(path)
					must(t, err)
					data, err := io.ReadAll(fd)
					must(t, errors.Join(err, fd.Close()))
					return data
				}
				if fail {
					if !bytes.Equal(read(target), oldData) || !bytes.Equal(read(temp), newData) {
						t.Fatal("failed installation lost old image or temp")
					}
				} else if !bytes.Equal(read(target), newData) {
					t.Fatal("incorrect installed data")
				}
				conflicts := existingConflicts(target, original)
				if conflict && !fail {
					if len(conflicts) != 1 || !bytes.Equal(read(conflicts[0]), oldData) {
						t.Fatal("old conflict data not preserved")
					}
				} else if len(conflicts) != 0 {
					t.Fatal("unexpected conflict copies")
				}
			})
		}
	}
}
