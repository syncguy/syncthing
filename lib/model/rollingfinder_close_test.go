// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"errors"
	"hash/adler32"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
)

type rollingSourceCloseFS struct {
	fs.Filesystem
	name              string
	readErr, closeErr error
	closes            int
}

func (f *rollingSourceCloseFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.name {
		return fd, err
	}
	return &rollingSourceCloseFile{File: fd, owner: f}, nil
}

type rollingSourceCloseFile struct {
	fs.File
	owner *rollingSourceCloseFS
}

func (f *rollingSourceCloseFile) ReadAt(p []byte, off int64) (int, error) {
	if f.owner.readErr != nil {
		return 0, f.owner.readErr
	}
	return f.File.ReadAt(p, off)
}

func (f *rollingSourceCloseFile) Close() error {
	f.owner.closes++
	return errors.Join(f.File.Close(), f.owner.closeErr)
}

func TestRollingFinderSourceCloseFailure(t *testing.T) {
	for _, readFailure := range []bool{false, true} {
		name := "all-blocks-accepted"
		if readFailure {
			name = "read-and-close"
		}
		t.Run(name, func(t *testing.T) {
			const width = protocol.MinBlockSize
			payload := make([]byte, 8*width)
			rand.New(rand.NewSource(46)).Read(payload)
			oldData := append([]byte("shift"), payload...)
			oldBlocks, err := scanner.Blocks(t.Context(), bytes.NewReader(oldData), width, int64(len(oldData)), nil)
			must(t, err)
			old := protocol.FileInfo{Name: "image", Size: int64(len(oldData)), RawBlockSize: width, Blocks: oldBlocks}
			old.BlocksHash = protocol.BlocksHash(old.Blocks)
			m, f := setupSendReceiveFolder(t, old)
			t.Cleanup(m.evCancel)
			f.WeakHashMinSizeMiB = 1
			writeFile(t, f.Filesystem(), old.Name, oldData)
			target := old
			target.Size = int64(len(payload))
			target.Blocks, err = scanner.Blocks(t.Context(), bytes.NewReader(payload), width, target.Size, nil)
			must(t, err)
			for i := range target.Blocks {
				b := &target.Blocks[i]
				b.WeakHash = adler32.Checksum(payload[b.Offset : b.Offset+int64(b.Size)])
			}
			target.BlocksHash = protocol.BlocksHash(target.Blocks)
			sub := m.evLogger.Subscribe(events.ItemFinished | events.ItemIndexResult)
			defer sub.Unsubscribe()
			in := make(chan copyBlocksState, 1)
			must(t, f.handleFile(t.Context(), target, in))
			state := <-in
			defer cleanupSharedPullerState(state.sharedPullerState)
			injectedClose := errors.New("injected old file Close")
			injectedRead := errors.New("injected old file ReadAt")
			fault := &rollingSourceCloseFS{Filesystem: f.Filesystem(), name: old.Name, closeErr: injectedClose}
			if readFailure {
				fault.readErr = injectedRead
			}
			coord := newRollingCoordinator(time.Now)
			grant := &rollingGrant{}
			coord.active = grant
			otherIteration := &rollingIteration{coord: coord}
			t.Cleanup(otherIteration.sealAndWait)
			other, owner := newRollingTestProducer(t, otherIteration, "other-folder", 0)
			coord.publish(other)
			assertRollingMode(t, coord, other, rollingLive)
			releases := 0
			reason := ""
			remaining := f.copyShiftedBlocksWithRelease(t.Context(), state, state.blocks, fault, func() {
				releases++
				if fault.closes != 1 || !errors.Is(state.failed(), injectedClose) {
					t.Error("grant returned before fatal source Close was recorded")
				}
				coord.release(grant)
			}, func(r string) { reason = r })
			if fault.closes != 1 || releases != 1 || reason != "source_close_error" {
				t.Fatalf("close=%d release=%d reason=%s", fault.closes, releases, reason)
			}
			waitRollingTestGrant(t, owner, 0)
			coord.mu.Lock()
			nextGrant := coord.active
			coord.mu.Unlock()
			if nextGrant == nil || nextGrant.p != other {
				t.Fatal("other folder did not acquire released Finder slot")
			}
			coord.release(nextGrant)
			if !errors.Is(state.failed(), injectedClose) || readFailure && !errors.Is(state.failed(), injectedRead) {
				t.Fatalf("source errors lost: %v", state.failed())
			}
			if !readFailure && (len(remaining) != 0 || state.Progress().CopiedFromOriginShifted != 8) {
				t.Fatal("fixture did not accept every block before Close")
			}
			if !state.releaseProducer() {
				t.Fatal("failed search did not elect finisher")
			}
			finish := make(chan *sharedPullerState, 1)
			finish <- state.sharedPullerState
			close(finish)
			updates := make(chan dbUpdateJob, 1)
			f.finisherRoutine(t.Context(), finish, updates, make(chan string, 1))
			if len(updates) != 0 {
				t.Fatal("failed Close published installation")
			}
			pending, err := f.hasInstallIntents()
			must(t, err)
			if pending {
				t.Fatal("failed Close began installation")
			}
			must(t, equalContents(f.Filesystem(), old.Name, oldData))
			ev, err := sub.Poll(time.Second)
			must(t, err)
			data := ev.Data.(map[string]any)
			message, _ := data["error"].(*string)
			if ev.Type != events.ItemFinished || data["indexStatus"] != "not_installed" ||
				data["attemptID"] != state.attemptID || message == nil || !strings.Contains(*message, injectedClose.Error()) {
				t.Fatalf("false installation success: %v", data)
			}
			if _, err := sub.Poll(20 * time.Millisecond); !errors.Is(err, events.ErrTimeout) {
				t.Fatalf("unexpected successful index receipt: %v", err)
			}
		})
	}
}
