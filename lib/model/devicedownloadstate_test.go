// Copyright (C) 2016 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"testing"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
)

func TestDeviceDownloadState(t *testing.T) {
	v1 := (protocol.Vector{}).Update(0)
	v2 := (protocol.Vector{}).Update(1)

	// file 1 version 1 part 1
	f1v1p1 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f1", Version: v1, BlockIndexes: []int{0, 1, 2}}
	f1v1p2 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f1", Version: v1, BlockIndexes: []int{3, 4, 5}}
	f1v1del := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeForget, Name: "f1", Version: v1, BlockIndexes: nil}
	f1v2p1 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f1", Version: v2, BlockIndexes: []int{10, 11, 12}}
	f1v2p2 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f1", Version: v2, BlockIndexes: []int{13, 14, 15}}
	f1v2del := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeForget, Name: "f1", Version: v2, BlockIndexes: nil}

	f2v1p1 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f2", Version: v1, BlockIndexes: []int{20, 21, 22}}
	f2v1p2 := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeAppend, Name: "f2", Version: v1, BlockIndexes: []int{23, 24, 25}}
	f2v1del := protocol.FileDownloadProgressUpdate{UpdateType: protocol.FileDownloadProgressUpdateTypeForget, Name: "f2", Version: v1, BlockIndexes: nil}

	tests := []struct {
		updates                  []protocol.FileDownloadProgressUpdate
		shouldHaveIndexesFrom    []protocol.FileDownloadProgressUpdate
		shouldNotHaveIndexesFrom []protocol.FileDownloadProgressUpdate
	}{
		{ // 1
			[]protocol.FileDownloadProgressUpdate{f1v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p2, f1v2p1, f1v2p2},
		},
		{ // 2
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2},
			[]protocol.FileDownloadProgressUpdate{f1v2p1, f1v2p2},
		},
		{ // 3
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v1del},
			nil,
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p1, f1v2p2},
		},
		{ // 4
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2del},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2},
			[]protocol.FileDownloadProgressUpdate{f1v2p1, f1v2p2},
		},
		{ // 5
			// v2 replaces old v1 data
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p1},
			[]protocol.FileDownloadProgressUpdate{f1v2p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p2},
		},
		{ // 6
			// v1 delete on v2 data does nothing
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p1, f1v1del},
			[]protocol.FileDownloadProgressUpdate{f1v2p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p2},
		},
		{ // 7
			// v2 replaces v1, v2 gets deleted, and v2 part 2 gets added.
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p1, f1v2del, f1v2p2},
			[]protocol.FileDownloadProgressUpdate{f1v2p2},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f1v1p2, f1v2p1},
		},
		// Multiple files in one go
		{ // 8
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f2v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f2v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p2, f2v1p2},
		},
		{ // 9
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f2v1p1, f2v1del},
			[]protocol.FileDownloadProgressUpdate{f1v1p1},
			[]protocol.FileDownloadProgressUpdate{f2v1p1, f2v1p1},
		},
		{ // 10
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f2v1del, f2v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p1, f2v1p1},
			[]protocol.FileDownloadProgressUpdate{f1v1p2, f2v1p2},
		},
	}

	for i, test := range tests {
		s := newDeviceDownloadState()
		s.Update("folder", test.updates)

		for _, expected := range test.shouldHaveIndexesFrom {
			for _, n := range expected.BlockIndexes {
				if !s.Has("folder", expected.Name, expected.Version, n) {
					t.Error("Test", i+1, "error:", expected.Name, expected.Version, "missing", n)
				}
			}
		}

		for _, unexpected := range test.shouldNotHaveIndexesFrom {
			for _, n := range unexpected.BlockIndexes {
				if s.Has("folder", unexpected.Name, unexpected.Version, n) {
					t.Error("Test", i+1, "error:", unexpected.Name, unexpected.Version, "has extra", n)
				}
			}
		}
	}
}

func TestDeviceDownloadStateReplayAndReset(t *testing.T) {
	s := newDeviceDownloadState()
	v := (protocol.Vector{}).Update(1)
	appendBlocks := func(indexes ...int) {
		s.Update("folder", []protocol.FileDownloadProgressUpdate{{
			Name: "target", Version: v, UpdateType: protocol.FileDownloadProgressUpdateTypeAppend,
			BlockSize: protocol.MinBlockSize, BlockIndexes: indexes,
		}})
	}
	appendBlocks(0, 1)
	appendBlocks(0, 1, 2, 2)
	if s.BytesDownloaded("folder") != 3*protocol.MinBlockSize || s.GetBlockCounts("folder")["target"] != 3 {
		t.Fatal("repeated prefix counted twice")
	}
	s.Reset()
	appendBlocks(2)
	if s.Has("folder", "target", v, 0) || !s.Has("folder", "target", v, 2) || s.BytesDownloaded("folder") != protocol.MinBlockSize {
		t.Fatal("previous generation survived reset")
	}
}

// A folder's incoming temporary availability must not survive a local
// pause, unshare or removal, nor should clearing it affect another folder.
func TestDeviceDownloadStateFolderLifecycle(t *testing.T) {
	for _, mode := range []string{"pause", "unshare", "remove"} {
		t.Run(mode, func(t *testing.T) {
			w, fcfg := newDefaultCfgWrapper(t)
			other := newFolderConfig()
			other.ID = "other"
			setFolder(t, w, other)
			m, conn := setupModelWithConnectionFromWrapper(t, w)
			defer cleanupModel(m)
			must(t, m.ClusterConfig(conn, &protocol.ClusterConfig{
				Folders: []protocol.Folder{
					{ID: fcfg.ID, Devices: []protocol.Device{{ID: myID}, {ID: device1}}},
					{ID: other.ID, Devices: []protocol.Device{{ID: myID}, {ID: device1}}},
				},
			}))
			m.mut.RLock()
			state := m.deviceDownloads[device1]
			m.mut.RUnlock()
			v := (protocol.Vector{}).Update(device1.Short())
			send := func(folder string, indexes ...int) {
				t.Helper()
				must(t, m.DownloadProgress(conn, &protocol.DownloadProgress{
					Folder: folder,
					Updates: []protocol.FileDownloadProgressUpdate{{
						Name: "image", Version: v, UpdateType: protocol.FileDownloadProgressUpdateTypeAppend,
						BlockSize: protocol.MinBlockSize, BlockIndexes: indexes,
					}},
				}))
			}
			send(fcfg.ID, 0, 2)
			send(other.ID, 1, 3)
			if !state.Has(fcfg.ID, "image", v, 2) || !state.Has(other.ID, "image", v, 3) {
				t.Fatal("fixture did not accept incoming progress")
			}
			switch mode {
			case "pause":
				pauseFolder(t, w, fcfg.ID, true)
			case "unshare":
				unshared := fcfg
				unshared.Devices = nil
				setFolder(t, w, unshared)
			case "remove":
				waiter, err := w.Modify(func(cfg *config.Configuration) {
					for i := range cfg.Folders {
						if cfg.Folders[i].ID == fcfg.ID {
							cfg.Folders = append(cfg.Folders[:i], cfg.Folders[i+1:]...)
							break
						}
					}
				})
				must(t, err)
				waiter.Wait()
			}
			if state.Has(fcfg.ID, "image", v, 0) || state.BytesDownloaded(fcfg.ID) != 0 {
				t.Error("obsolete folder progress survived configuration change")
			}
			send(fcfg.ID, 5)
			if state.Has(fcfg.ID, "image", v, 5) || state.BytesDownloaded(fcfg.ID) != 0 {
				t.Error("inactive folder retained incoming progress")
			}
			if !state.Has(other.ID, "image", v, 1) || !state.Has(other.ID, "image", v, 3) ||
				state.BytesDownloaded(other.ID) != 2*protocol.MinBlockSize {
				t.Fatal("unaffected folder lost progress")
			}
			if mode == "pause" {
				pauseFolder(t, w, fcfg.ID, false)
			} else {
				setFolder(t, w, fcfg)
			}
			send(fcfg.ID, 6)
			if !state.Has(fcfg.ID, "image", v, 6) || state.Has(fcfg.ID, "image", v, 0) ||
				state.BytesDownloaded(fcfg.ID) != protocol.MinBlockSize {
				t.Error("reactivated folder did not start a fresh progress generation")
			}
		})
	}
}
