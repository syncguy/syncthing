// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
	protocolmocks "github.com/syncthing/syncthing/lib/protocol/mocks"
)

var timeout = 100 * time.Millisecond

func caller(skip int) string {
	_, file, line, ok := runtime.Caller(skip + 1)
	if !ok {
		return "unknown"
	}
	return fmt.Sprintf("%s:%d", filepath.Base(file), line)
}

func expectEvent(w events.Subscription, t *testing.T, size int) {
	event, err := w.Poll(timeout)
	if err != nil {
		t.Fatal("Unexpected error:", err, "at", caller(1))
	}
	if event.Type != events.DownloadProgress {
		t.Fatal("Unexpected event:", event, "at", caller(1))
	}
	data := event.Data.(map[string]map[string]*PullerProgress)
	if len(data) != size {
		t.Fatal("Unexpected event data size:", data, "at", caller(1))
	}
}

func expectTimeout(w events.Subscription, t *testing.T) {
	event, err := w.Poll(timeout)
	if err != events.ErrTimeout {
		t.Fatalf("Unexpected event: %#v, error: %v at %s", event, err, caller(1))
	}
}

func TestProgressEmitter(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	evLogger := events.NewLogger()
	go evLogger.Serve(ctx)

	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	waiter, err := c.Modify(func(cfg *config.Configuration) {
		cfg.Options.ProgressUpdateIntervalS = 60
		cfg.Options.TempIndexMinBlocks = 0
	})
	if err != nil {
		t.Fatal(err)
	}
	waiter.Wait()

	p := NewProgressEmitter(c, evLogger)
	defer p.timer.Stop()
	p.minBlocks = 0
	fc := newFakeConnection(protocol.DeviceID{}, nil)
	p.temporaryIndexSubscribe(fc, []string{"folder"})

	const w = protocol.MinBlockSize
	file := protocol.FileInfo{
		Name: "target", Size: w + 17,
		Blocks: []protocol.BlockInfo{
			{Size: w, Hash: []byte{1}}, {Offset: w, Size: 17, Hash: []byte{2}},
		},
	}
	s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	s.bindFileContext(ctx, 1)
	s.startProducer()
	p.Register(s)
	if output, changed, updates := p.tick(); !changed || len(output) != 1 || len(updates) != 0 {
		t.Fatalf("register tick: %v %t %v", output, changed, updates)
	}
	if !s.acceptCopy(file.Blocks[0], pullerNativeOther) {
		t.Fatal(s.failed())
	}
	ticket, err := s.reserveTicket(ctx, file.Blocks[1])
	if err != nil || s.releaseProducer() {
		t.Fatal("reserve:", err)
	}
	before, changed, updates := p.tick()
	if !changed || before["folder"]["target"].BytesDone != w ||
		before["folder"]["target"].PendingBytes != 17 || len(updates) != 1 ||
		len(updates[0].updates) != 1 || len(updates[0].updates[0].BlockIndexes) != 1 ||
		updates[0].updates[0].BlockIndexes[0] != 0 {
		t.Fatalf("before: %+v changed=%t updates=%v", before["folder"]["target"], changed, updates)
	}
	if _, changed, updates := p.tick(); changed || len(updates) != 0 {
		t.Fatal("unchanged tick published again")
	}
	if !s.beginTicket(ticket) {
		t.Fatal("ticket not admitted")
	}
	if !s.completeTicket(ctx, ticket, pullResult{ok: true, source: pullerNetwork}) {
		t.Fatal("last ticket did not elect finisher")
	}
	after, changed, updates := p.tick()
	got := after["folder"]["target"]
	if !changed || got.BytesDone != file.Size || got.PendingBytes != 0 || got.Pulling != 0 ||
		got.Phase != "finishing" || len(updates) != 1 || len(updates[0].updates) != 1 ||
		len(updates[0].updates[0].BlockIndexes) != 1 || updates[0].updates[0].BlockIndexes[0] != 1 {
		t.Fatalf("after: %+v changed=%t updates=%v", got, changed, updates)
	}
	if before["folder"]["target"].BytesDone != w {
		t.Fatal("published snapshot was mutated")
	}
	if _, changed, updates := p.tick(); changed || len(updates) != 0 {
		t.Fatal("duplicate final tick")
	}

	// A replacement connection must receive the full current prefix even
	// though the UI state has not changed.
	next := newFakeConnection(protocol.DeviceID{}, nil)
	p.temporaryIndexSubscribe(next, []string{"folder"})
	p.temporaryIndexUnsubscribe(fc)
	if _, changed, updates := p.tick(); changed || len(updates) != 2 ||
		len(updates[0].updates) != 1 || updates[0].updates[0].UpdateType != protocol.FileDownloadProgressUpdateTypeForget ||
		len(updates[1].updates) != 1 || len(updates[1].updates[0].BlockIndexes) != 2 {
		t.Fatalf("reconnect: changed=%t updates=%v", changed, updates)
	}
	p.Deregister(s)
	if output, changed, updates := p.tick(); !changed || len(output) != 0 || len(updates) != 1 ||
		len(updates[0].updates) != 1 || updates[0].updates[0].UpdateType != protocol.FileDownloadProgressUpdateTypeForget {
		t.Fatalf("deregister: %v %t %v", output, changed, updates)
	}
	if _, changed, updates := p.tick(); changed || len(updates) != 0 {
		t.Fatal("duplicate forget")
	}
}

// The deterministic tick test above checks the exact state. This test
// also exercises the real timer, event logger and Serve delivery path.
func TestProgressEmitterServe(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	evLogger := events.NewLogger()
	go evLogger.Serve(ctx)
	w := evLogger.Subscribe(events.DownloadProgress)
	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	waiter, err := c.Modify(func(cfg *config.Configuration) {
		cfg.Options.ProgressUpdateIntervalS = 60
	})
	if err != nil {
		t.Fatal(err)
	}
	waiter.Wait()
	p := NewProgressEmitter(c, evLogger)
	p.interval = time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Serve(ctx)
	}()
	defer func() {
		cancel()
		<-done
		p.timer.Stop()
	}()

	file := protocol.FileInfo{Name: "target", Size: 17, Blocks: []protocol.BlockInfo{{Size: 17, Hash: []byte{1}}}}
	s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	s.bindFileContext(ctx, 1)
	s.startProducer()
	ticket, err := s.reserveTicket(ctx, file.Blocks[0])
	if err != nil || s.releaseProducer() {
		t.Fatal("reserve:", err)
	}
	p.Register(s)

	expect := func(bytes, pending int64, phase string) {
		t.Helper()
		event, err := w.Poll(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		got := event.Data.(map[string]map[string]*PullerProgress)["folder"]["target"]
		if got == nil || got.BytesDone != bytes || got.PendingBytes != pending || got.Phase != phase {
			t.Fatalf("unexpected progress: %+v", got)
		}
	}
	expect(0, 17, "network")
	expectTimeout(w, t)
	if !s.beginTicket(ticket) {
		t.Fatal("ticket not admitted")
	}
	if !s.completeTicket(ctx, ticket, pullResult{ok: true, source: pullerNetwork}) {
		t.Fatal("expected finisher")
	}
	expect(17, 0, "finishing")
	expectTimeout(w, t)
	p.Deregister(s)
	expectEvent(w, t, 0)
	expectTimeout(w, t)
}

func TestSendDownloadProgressMessages(t *testing.T) {
	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	waiter, err := c.Modify(func(cfg *config.Configuration) {
		cfg.Options.ProgressUpdateIntervalS = 60 // irrelevant, but must be positive
		cfg.Options.TempIndexMinBlocks = 10
	})
	if err != nil {
		t.Fatal(err)
	}
	waiter.Wait()

	fc := newFakeConnection(protocol.DeviceID{}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	evLogger := events.NewLogger()
	go evLogger.Serve(ctx)
	defer cancel()

	p := NewProgressEmitter(c, evLogger)
	p.temporaryIndexSubscribe(fc, []string{"folder", "folder2"})
	p.registry["folder"] = make(map[string]*sharedPullerState)
	p.registry["folder2"] = make(map[string]*sharedPullerState)
	p.registry["folderXXX"] = make(map[string]*sharedPullerState)

	expect := func(updateIdx int, state *sharedPullerState, updateType protocol.FileDownloadProgressUpdateType, version protocol.Vector, blocks []int, remove bool) {
		messageIdx := -1
		for i, msg := range fc.downloadProgressMessages {
			if msg.folder == state.folder {
				messageIdx = i
				break
			}
		}
		if messageIdx < 0 {
			t.Errorf("Message for folder %s does not exist at %s", state.folder, caller(1))
		}

		msg := fc.downloadProgressMessages[messageIdx]

		// Don't know the index (it's random due to iterating maps)
		if updateIdx == -1 {
			for i, upd := range msg.updates {
				if upd.Name == state.file.Name {
					updateIdx = i
					break
				}
			}
		}

		if updateIdx == -1 {
			t.Errorf("Could not find update for %s at %s", state.file.Name, caller(1))
		}

		if updateIdx > len(msg.updates)-1 {
			t.Errorf("Update at index %d does not exist at %s", updateIdx, caller(1))
		}

		update := msg.updates[updateIdx]

		if update.UpdateType != updateType {
			t.Errorf("Wrong update type at %s", caller(1))
		}

		if !update.Version.Equal(version) {
			t.Errorf("Wrong version at %s", caller(1))
		}

		if len(update.BlockIndexes) != len(blocks) {
			t.Errorf("Wrong indexes. Have %d expect %d at %s", len(update.BlockIndexes), len(blocks), caller(1))
		}
		for i := range update.BlockIndexes {
			if update.BlockIndexes[i] != blocks[i] {
				t.Errorf("Index %d incorrect at %s", i, caller(1))
			}
		}

		if remove {
			fc.downloadProgressMessages = append(fc.downloadProgressMessages[:messageIdx], fc.downloadProgressMessages[messageIdx+1:]...)
		}
	}
	expectEmpty := func() {
		if len(fc.downloadProgressMessages) > 0 {
			t.Errorf("Still have something at %s: %#v", caller(1), fc.downloadProgressMessages)
		}
	}

	now := time.Now()
	tick := func() time.Time {
		now = now.Add(time.Second)
		return now
	}

	if len(fc.downloadProgressMessages) != 0 {
		t.Error("Expected no requests")
	}

	v1 := (protocol.Vector{}).Update(0)
	v2 := (protocol.Vector{}).Update(1)

	// Requires more than 10 blocks to work.
	blocks := make([]protocol.BlockInfo, 11)

	state1 := &sharedPullerState{
		folder: "folder",
		file: protocol.FileInfo{
			Name:    "state1",
			Version: v1,
			Blocks:  blocks,
		},
		availableUpdated: time.Now(),
	}
	p.registry["folder"]["1"] = state1

	// Has no blocks, hence no message is sent
	sendMsgs(p)
	expectEmpty()

	// Returns update for puller with new extra blocks
	state1.available = []int{1}
	sendMsgs(p)

	expect(0, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1}, true)
	expectEmpty()

	// Does nothing if nothing changes
	sendMsgs(p)
	expectEmpty()

	// Does nothing if timestamp updated, but no new blocks (should never happen)
	state1.availableUpdated = tick()

	sendMsgs(p)
	expectEmpty()

	// An appended position must be announced even at the same clock tick.
	state1.available = []int{1, 2}
	sendMsgs(p)
	expect(0, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{2}, true)
	expectEmpty()

	// A timestamp change alone must not announce the position again.
	state1.availableUpdated = tick()
	sendMsgs(p)
	expectEmpty()

	// A new attempt at the same timestamp and version replaces the prefix.
	state1.attemptID++
	sendMsgs(p)
	expect(0, state1, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, false)
	expect(1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2}, true)
	expectEmpty()

	// Returns forget and update if puller version has changed
	state1.file.Version = v2

	sendMsgs(p)

	expect(0, state1, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, false)
	expect(1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v2, []int{1, 2}, true)
	expectEmpty()

	// Returns forget and append if sharedPullerState creation timer changes.

	state1.available = []int{1}
	state1.availableUpdated = tick()
	state1.created = tick()

	sendMsgs(p)

	expect(0, state1, protocol.FileDownloadProgressUpdateTypeForget, v2, nil, false)
	expect(1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v2, []int{1}, true)
	expectEmpty()

	// Sends an empty update if new file exists, but does not have any blocks yet. (To indicate that the old blocks are no longer available)
	state1.file.Version = v1
	state1.available = nil
	state1.availableUpdated = tick()

	sendMsgs(p)

	expect(0, state1, protocol.FileDownloadProgressUpdateTypeForget, v2, nil, false)
	expect(1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, nil, true)
	expectEmpty()

	// Updates for multiple files and folders can be combined
	state1.available = []int{1, 2, 3}
	state1.availableUpdated = tick()

	state2 := &sharedPullerState{
		folder: "folder2",
		file: protocol.FileInfo{
			Name:    "state2",
			Version: v1,
			Blocks:  blocks,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	state3 := &sharedPullerState{
		folder: "folder",
		file: protocol.FileInfo{
			Name:    "state3",
			Version: v1,
			Blocks:  blocks,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	state4 := &sharedPullerState{
		folder: "folder2",
		file: protocol.FileInfo{
			Name:    "state4",
			Version: v1,
			Blocks:  blocks,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	p.registry["folder2"]["2"] = state2
	p.registry["folder"]["3"] = state3
	p.registry["folder2"]["4"] = state4

	sendMsgs(p)

	expect(-1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, false)
	expect(-1, state3, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, true)
	expect(-1, state2, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, false)
	expect(-1, state4, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, true)
	expectEmpty()

	// Returns forget if puller no longer exists, as well as updates if it has been updated.
	state1.available = []int{1, 2, 3, 4, 5}
	state1.availableUpdated = tick()
	state2.available = []int{1, 2, 3, 4, 5}
	state2.availableUpdated = tick()

	delete(p.registry["folder"], "3")
	delete(p.registry["folder2"], "4")

	sendMsgs(p)

	expect(-1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{4, 5}, false)
	expect(-1, state3, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, true)
	expect(-1, state2, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{4, 5}, false)
	expect(-1, state4, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, true)
	expectEmpty()

	// Deletions are sent only once (actual bug I found writing the tests)
	sendMsgs(p)
	sendMsgs(p)
	expectEmpty()

	// Not sent for "inactive" (symlinks, dirs, or wrong folder) pullers
	// Directory
	state5 := &sharedPullerState{
		folder: "folder",
		file: protocol.FileInfo{
			Name:    "state5",
			Version: v1,
			Type:    protocol.FileInfoTypeDirectory,
			Blocks:  blocks,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	// Symlink
	state6 := &sharedPullerState{
		folder: "folder",
		file: protocol.FileInfo{
			Name:    "state6",
			Version: v1,
			Type:    protocol.FileInfoTypeSymlink,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	// Some other directory
	state7 := &sharedPullerState{
		folder: "folderXXX",
		file: protocol.FileInfo{
			Name:    "state7",
			Version: v1,
			Blocks:  blocks,
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	// Less than 10 blocks
	state8 := &sharedPullerState{
		folder: "folder",
		file: protocol.FileInfo{
			Name:    "state8",
			Version: v1,
			Blocks:  blocks[:3],
		},
		available:        []int{1, 2, 3},
		availableUpdated: time.Now(),
	}
	p.registry["folder"]["5"] = state5
	p.registry["folder"]["6"] = state6
	p.registry["folderXXX"]["7"] = state7
	p.registry["folder"]["8"] = state8

	sendMsgs(p)

	expectEmpty()

	// Device is no longer subscribed to a particular folder
	delete(p.registry["folder"], "1")  // Clean up first
	delete(p.registry["folder2"], "2") // Clean up first

	sendMsgs(p)
	expect(-1, state1, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, true)
	expect(-1, state2, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, true)

	expectEmpty()

	p.registry["folder"]["1"] = state1
	p.registry["folder2"]["2"] = state2
	p.registry["folder"]["3"] = state3
	p.registry["folder2"]["4"] = state4

	sendMsgs(p)

	expect(-1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3, 4, 5}, false)
	expect(-1, state3, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, true)
	expect(-1, state2, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3, 4, 5}, false)
	expect(-1, state4, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, true)
	expectEmpty()

	p.temporaryIndexUnsubscribe(fc)
	p.temporaryIndexSubscribe(fc, []string{"folder"})

	sendMsgs(p)

	// The new subscription has no previous history. Advertise the full
	// current prefix only for the subscribed folder.
	expect(-1, state1, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3, 4, 5}, false)
	expect(-1, state3, protocol.FileDownloadProgressUpdateTypeAppend, v1, []int{1, 2, 3}, true)
	expectEmpty()

	// Cleanup when device no longer exists
	p.temporaryIndexUnsubscribe(fc)

	sendMsgs(p)
	_, ok := p.sentDownloadStates[fc.DeviceID()]
	if ok {
		t.Error("Should not be there")
	}
}

func sendMsgs(p *ProgressEmitter) {
	p.mut.Lock()
	updates := p.computeProgressUpdates()
	p.mut.Unlock()
	ctx := context.Background()
	for _, update := range updates {
		update.send(ctx)
	}
}

func TestProgressEmitterDisableReplay(t *testing.T) {
	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	cfg := c.RawCopy()
	cfg.Options.ProgressUpdateIntervalS = 60
	cfg.Options.TempIndexMinBlocks = 0
	p := NewProgressEmitter(c, events.NewLogger())
	defer p.timer.Stop()
	p.CommitConfiguration(config.Configuration{}, cfg)
	// Consume the initial clear when the wrapper started disabled.
	p.tick()
	fc := newFakeConnection(protocol.DeviceID{}, nil)
	p.temporaryIndexSubscribe(fc, []string{"folder"})
	file := protocol.FileInfo{Name: "target", Size: protocol.MinBlockSize, Blocks: []protocol.BlockInfo{{Size: protocol.MinBlockSize, Hash: []byte{1}}}}
	s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	s.startProducer()
	if !s.acceptCopy(file.Blocks[0], pullerNativeOther) {
		t.Fatal(s.failed())
	}
	p.Register(s)
	receiver := newDeviceDownloadState()
	apply := func(updates []progressUpdate) {
		for _, update := range updates {
			receiver.Update(update.folder, update.updates)
		}
	}
	_, _, updates := p.tick()
	apply(updates)
	if receiver.GetBlockCounts("folder")["target"] != 1 {
		t.Fatal("missing initial announcement")
	}
	off := cfg
	off.Options.ProgressUpdateIntervalS = 0
	p.CommitConfiguration(cfg, off)
	output, changed, updates := p.tick()
	apply(updates)
	if !changed || len(output) != 0 || p.BytesCompleted("folder") != 0 || receiver.GetBlockCounts("folder")["target"] != 0 {
		t.Fatal("disable did not clear published state")
	}
	p.Deregister(s)
	next := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	next.startProducer()
	if !next.acceptCopy(file.Blocks[0], pullerNativeOther) {
		t.Fatal(next.failed())
	}
	p.Register(next)
	p.Deregister(s)
	p.CommitConfiguration(off, cfg)
	output, changed, updates = p.tick()
	apply(updates)
	if !changed || output["folder"]["target"].BytesDone != file.Size || receiver.GetBlockCounts("folder")["target"] != 1 {
		t.Fatal("active replacement was not restored")
	}
	p.temporaryIndexSubscribe(fc, nil)
	_, _, updates = p.tick()
	apply(updates)
	if receiver.GetBlockCounts("folder")["target"] != 0 {
		t.Fatal("empty subscription did not clear peer")
	}
}

func TestProgressEmitterInterruptedForget(t *testing.T) {
	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	cfg := c.RawCopy()
	cfg.Options.ProgressUpdateIntervalS = 60
	cfg.Options.TempIndexMinBlocks = 0
	p := NewProgressEmitter(c, events.NewLogger())
	defer p.timer.Stop()
	p.CommitConfiguration(config.Configuration{}, cfg)
	p.tick()
	fc := newFakeConnection(protocol.DeviceID{}, nil)
	p.temporaryIndexSubscribe(fc, []string{"folder"})
	file := protocol.FileInfo{Name: "target", Size: protocol.MinBlockSize, Blocks: []protocol.BlockInfo{{Size: protocol.MinBlockSize, Hash: []byte{1}}}}
	s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	s.startProducer()
	if !s.acceptCopy(file.Blocks[0], pullerNativeOther) {
		t.Fatal(s.failed())
	}
	p.Register(s)
	_, _, updates := p.tick()
	receiver := newDeviceDownloadState()
	for _, update := range updates {
		receiver.Update(update.folder, update.updates)
	}
	p.Deregister(s)
	_, _, updates = p.tick()
	if len(updates) != 1 {
		t.Fatal("missing planned Forget")
	}
	p.mut.Lock()
	p.rememberInterruptedLocked(updates)
	p.mut.Unlock()
	p.temporaryIndexUnsubscribe(fc, true)
	next := newFakeConnection(protocol.DeviceID{}, nil)
	p.temporaryIndexSubscribe(next, []string{"folder"})
	_, _, updates = p.tick()
	for _, update := range updates {
		if update.conn != next {
			t.Fatal("stale connection")
		}
		receiver.Update(update.folder, update.updates)
	}
	if receiver.GetBlockCounts("folder")["target"] != 0 {
		t.Fatal("interrupted Forget was lost during promotion")
	}
}

type blockedProgressConnection struct {
	protocol.Connection
	receiver      *deviceDownloadState
	entered       chan struct{}
	messages      chan protocol.FileDownloadProgressUpdateType
	blocked       bool
	forgetBlocked bool
}

func (c *blockedProgressConnection) DownloadProgress(ctx context.Context, p *protocol.DownloadProgress) {
	if !c.blocked {
		c.blocked = true
		close(c.entered)
		<-ctx.Done()
		// Simulate uncertain delivery: the peer may have received the
		// Append even though our send was cancelled.
	}
	c.receiver.Update(p.Folder, p.Updates)
	for _, update := range p.Updates {
		c.messages <- update.UpdateType
	}
	// Force the first disabling Forget to be delivered but still in
	// flight when the test re-enables progress. Receiving the message
	// does not establish that Serve has committed its send batch.
	if !c.forgetBlocked && len(p.Updates) == 1 && p.Updates[0].UpdateType == protocol.FileDownloadProgressUpdateTypeForget {
		c.forgetBlocked = true
		<-ctx.Done()
	}
}

func TestProgressEmitterBlockedSendDisable(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	logger := events.NewLogger()
	go logger.Serve(ctx)
	c, cfgCancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cfgCancel()
	w, err := c.Modify(func(cfg *config.Configuration) {
		cfg.Options.ProgressUpdateIntervalS = 60
		cfg.Options.TempIndexMinBlocks = 0
	})
	must(t, err)
	w.Wait()
	cfg := c.RawCopy()
	p := NewProgressEmitter(c, logger)
	fc := &blockedProgressConnection{
		Connection: newFakeConnection(protocol.DeviceID{}, nil),
		receiver:   newDeviceDownloadState(),
		entered:    make(chan struct{}),
		messages:   make(chan protocol.FileDownloadProgressUpdateType, 8),
	}
	file := protocol.FileInfo{Name: "target", Size: protocol.MinBlockSize, Blocks: []protocol.BlockInfo{{Size: protocol.MinBlockSize, Hash: []byte{1}}}}
	s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
	s.startProducer()
	if !s.acceptCopy(file.Blocks[0], pullerNativeOther) {
		t.Fatal(s.failed())
	}
	p.Register(s)
	p.temporaryIndexSubscribe(fc, []string{"folder"})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Serve(ctx)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	}()
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for progress transition")
		}
	}
	expect := func(want protocol.FileDownloadProgressUpdateType) {
		t.Helper()
		select {
		case got := <-fc.messages:
			if got != want {
				t.Fatalf("update=%v want=%v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for progress message")
		}
	}
	wait(fc.entered)
	off := cfg
	off.Options.ProgressUpdateIntervalS = 0
	committed := make(chan struct{})
	go func() {
		p.CommitConfiguration(cfg, off)
		close(committed)
	}()
	wait(committed)
	if p.BytesCompleted("folder") != 0 {
		t.Fatal("disabled registry must report zero")
	}
	expect(protocol.FileDownloadProgressUpdateTypeAppend)
	expect(protocol.FileDownloadProgressUpdateTypeForget)
	if fc.receiver.GetBlockCounts("folder")["target"] != 0 {
		t.Fatal("uncertain Append survived disabling Forget")
	}
	p.CommitConfiguration(off, cfg)
	// The first Forget was delivered, but its batch was interrupted.
	// Conservative replay must Forget again before the new Append.
	expect(protocol.FileDownloadProgressUpdateTypeForget)
	expect(protocol.FileDownloadProgressUpdateTypeAppend)
	if fc.receiver.GetBlockCounts("folder")["target"] != 1 {
		t.Fatal("active download was not replayed")
	}
}

func TestProgressEmitterIncomingPromotion(t *testing.T) {
	w, fcfg := newDefaultCfgWrapper(t)
	m := setupModel(t, w)
	defer cleanupModel(m)
	first := addFakeConn(m, device1, fcfg.ID)
	second := newFakeConnection(device1, m)
	m.AddConnection(second, protocol.Hello{})
	must(t, m.ClusterConfig(second, &protocol.ClusterConfig{Secondary: true}))

	m.mut.RLock()
	receiver := m.deviceDownloads[device1]
	m.mut.RUnlock()
	v := (protocol.Vector{}).Update(1)
	appendBlocks := func(conn protocol.Connection, name string, indexes ...int) {
		must(t, m.DownloadProgress(conn, &protocol.DownloadProgress{
			Folder: fcfg.ID,
			Updates: []protocol.FileDownloadProgressUpdate{{
				Name: name, Version: v, UpdateType: protocol.FileDownloadProgressUpdateTypeAppend,
				BlockSize: protocol.MinBlockSize, BlockIndexes: indexes,
			}},
		}))
	}
	appendBlocks(first, "target", 0, 1)
	appendBlocks(first, "finished", 0)
	appendBlocks(second, "target", 3) // secondary cannot publish progress
	if receiver.GetBlockCounts(fcfg.ID)["target"] != 2 || receiver.Has(fcfg.ID, "target", v, 3) {
		t.Fatal("secondary progress modified the incoming primary state")
	}

	first.Close(fmt.Errorf("test primary disconnected"))
	must(t, m.ClusterConfig(second, &protocol.ClusterConfig{
		Folders: []protocol.Folder{{
			ID: fcfg.ID,
			Devices: []protocol.Device{
				{ID: myID},
				{ID: device1},
			},
		}},
	}))
	m.mut.RLock()
	same := m.deviceDownloads[device1] == receiver
	m.mut.RUnlock()
	if !same {
		t.Fatal("index handler's download state pointer was replaced")
	}
	appendBlocks(second, "target", 2)
	appendBlocks(second, "target", 2)
	appendBlocks(first, "target", 0, 1) // late message from former primary
	counts := receiver.GetBlockCounts(fcfg.ID)
	if counts["target"] != 1 || counts["finished"] != 0 ||
		receiver.Has(fcfg.ID, "target", v, 0) || !receiver.Has(fcfg.ID, "target", v, 2) ||
		receiver.BytesDownloaded(fcfg.ID) != protocol.MinBlockSize {
		t.Fatalf("incorrect promoted state: %v", counts)
	}
}

func TestProgressEmitterOutgoingPromotionGate(t *testing.T) {
	c, cancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
	defer os.Remove(c.ConfigPath())
	defer cancel()
	p := NewProgressEmitter(c, events.NoopLogger)
	defer p.timer.Stop()
	fc := newFakeConnection(device1, nil)
	id := fc.ConnectionID()
	m := &model{
		progressEmitter:     p,
		connections:         map[string]protocol.Connection{id: fc},
		deviceConnIDs:       map[protocol.DeviceID][]string{device1: {id}},
		progressFolders:     map[protocol.DeviceID][]string{device1: {"folder"}},
		progressReadyConnID: make(map[protocol.DeviceID]string),
	}
	m.subscribeProgressLocked(device1)
	if p.connections[device1] != nil {
		t.Fatal("published before outgoing ClusterConfig handoff")
	}
	m.progressReadyConnID[device1] = id
	m.subscribeProgressLocked(device1)
	if p.connections[device1] != fc || len(p.foldersByConns[device1]) != 1 {
		t.Fatal("did not activate after outgoing ClusterConfig handoff")
	}
	m.progressFolders[device1] = nil
	m.subscribeProgressLocked(device1)
	if len(p.foldersByConns[device1]) != 0 {
		t.Fatal("empty subscription was discarded")
	}
}

// A subscription can disappear and return before Serve gets its next tick.
// The receiver has already invalidated F; H and the other peer must retain
// their histories. F needs a full replay, not just subsequent deltas.
func TestProgressEmitterFolderResubscribe(t *testing.T) {
	for _, mode := range []string{"completed-forget", "interrupted-forget", "before-tick"} {
		t.Run(mode, func(t *testing.T) {
			c, cancel := newConfigWrapper(config.Configuration{Version: config.CurrentVersion})
			defer os.Remove(c.ConfigPath())
			defer cancel()
			cfg := c.RawCopy()
			cfg.Options.ProgressUpdateIntervalS = 60
			cfg.Options.TempIndexMinBlocks = 0
			p := NewProgressEmitter(c, events.NoopLogger)
			defer p.timer.Stop()
			p.CommitConfiguration(config.Configuration{}, cfg)
			p.tick()
			first := newFakeConnection(device1, nil)
			second := newFakeConnection(device2, nil)
			p.temporaryIndexSubscribe(first, []string{"F", "H"})
			p.temporaryIndexSubscribe(second, []string{"F", "H"})
			const size = protocol.MinBlockSize
			version := (protocol.Vector{}).Update(device1.Short())
			file := protocol.FileInfo{
				Name: "image", Size: 3 * size, RawBlockSize: size, Version: version,
				Blocks: []protocol.BlockInfo{
					{Size: size, Hash: []byte{1}},
					{Offset: size, Size: size, Hash: []byte{2}},
					{Offset: 2 * size, Size: size, Hash: []byte{3}},
				},
			}
			for _, folder := range []string{"F", "H"} {
				state := newSharedPullerState(file, nil, folder, "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
				state.startProducer()
				if !state.acceptCopy(file.Blocks[0], pullerNativeOther) || !state.acceptCopy(file.Blocks[2], pullerNativeOther) {
					t.Fatal(state.failed())
				}
				p.Register(state)
			}
			receivers := map[protocol.DeviceID]*deviceDownloadState{
				device1: newDeviceDownloadState(),
				device2: newDeviceDownloadState(),
			}
			apply := func(updates []progressUpdate) {
				t.Helper()
				for _, update := range updates {
					receivers[update.conn.DeviceID()].Update(update.folder, update.updates)
				}
			}
			_, _, updates := p.tick()
			apply(updates)
			for _, receiver := range receivers {
				if !receiver.Has("F", "image", version, 2) || !receiver.Has("H", "image", version, 2) {
					t.Fatal("missing initial announcements")
				}
			}
			p.temporaryIndexSubscribe(first, []string{"H"})
			receivers[device1].ForgetFolder("F")
			if mode != "before-tick" {
				_, _, updates = p.tick()
				if len(updates) != 1 || updates[0].conn != first || updates[0].folder != "F" ||
					len(updates[0].updates) != 1 || updates[0].updates[0].UpdateType != protocol.FileDownloadProgressUpdateTypeForget ||
					!updates[0].updates[0].Version.Equal(version) {
					t.Fatalf("incorrect scoped Forget: %v", updates)
				}
				if mode == "completed-forget" {
					apply(updates)
				} else {
					p.mut.Lock()
					p.rememberInterruptedLocked(updates)
					p.mut.Unlock()
				}
			}
			p.temporaryIndexSubscribe(first, []string{"F", "H"})
			_, _, updates = p.tick()
			seenForget := mode == "completed-forget"
			seenAppend := false
			for _, update := range updates {
				if update.conn != first {
					t.Error("subscription change disturbed second peer")
				}
				if update.folder != "F" {
					t.Fatalf("uncertain F batch disturbed unrelated folder %s", update.folder)
				}
				for _, msg := range update.updates {
					if !msg.Version.Equal(version) {
						t.Fatal("replay used the wrong version")
					}
					switch msg.UpdateType {
					case protocol.FileDownloadProgressUpdateTypeForget:
						if seenAppend {
							t.Fatal("Forget after Append")
						}
						seenForget = true
					case protocol.FileDownloadProgressUpdateTypeAppend:
						if !seenForget || !slices.Equal(msg.BlockIndexes, []int{0, 2}) {
							t.Fatalf("incomplete or unordered replay: %v", msg)
						}
						seenAppend = true
					}
				}
			}
			if !seenAppend {
				t.Fatal("missing replay Append")
			}
			apply(updates)
			for _, receiver := range receivers {
				for _, folder := range []string{"F", "H"} {
					if !receiver.Has(folder, "image", version, 0) || !receiver.Has(folder, "image", version, 2) ||
						receiver.Has(folder, "image", version, 1) || receiver.GetBlockCounts(folder)["image"] != 2 {
						t.Errorf("missing exact replay or retained state in %s, mode %s", folder, mode)
					}
				}
			}
			if _, _, updates := p.tick(); len(updates) != 0 {
				t.Fatal("duplicate publication after replay")
			}
		})
	}
}

// Short-lived files may leave the registry empty between registrations.
// They must not postpone an already scheduled publication indefinitely.
func TestProgressEmitterRegistrationCadence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Second
		p := &ProgressEmitter{
			registry: make(map[string]map[string]*sharedPullerState),
			interval: interval,
			timer:    time.NewTimer(time.Hour),
		}
		p.timer.Stop()
		defer p.timer.Stop()
		start := time.Now()
		ticks := 0
		publications := 0
		for i := 0; i < 100; i++ {
			file := protocol.FileInfo{
				Name: fmt.Sprintf("file-%03d", i), Size: 17,
				Blocks: []protocol.BlockInfo{{Size: 17, Hash: []byte{1}}},
			}
			s := newSharedPullerState(file, nil, "folder", "", file.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
			p.Register(s)
			time.Sleep(interval / 10)
			select {
			case <-p.timer.C:
				ticks++
				output, changed, _ := p.tick()
				if changed {
					publications++
				}
				if output["folder"][file.Name] == nil {
					t.Fatal("scheduled tick did not see active file")
				}
				if time.Since(start) > time.Duration(ticks)*interval {
					t.Error("scheduled publication was postponed")
				}
			default:
			}
			p.Deregister(s)
		}
		if ticks != 10 || publications != 10 {
			t.Errorf("in ten virtual intervals: ticks=%d publications=%d, want 10 each", ticks, publications)
		}
		// The final empty snapshot also has to be published on time,
		// followed by a quiet idle period rather than a busy timer.
		time.Sleep(interval)
		select {
		case <-p.timer.C:
			output, changed, _ := p.tick()
			if !changed || len(output) != 0 {
				t.Error("missing final empty snapshot")
			}
		default:
			t.Error("missing final scheduled tick")
		}
		time.Sleep(interval)
		select {
		case <-p.timer.C:
			t.Error("idle emitter continued scheduling ticks")
		default:
		}
	})
}

// Exercise production ClusterConfig, model lifecycle, progress emitter and
// receiver over real BEP TCP connections. No data requests or real backup
// files are needed: only the synthetic accepted-block state is registered.
func TestProgressEmitterTCPFolderLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	w, firstFolder := newDefaultCfgWrapper(t)
	otherFolder := newFolderConfig()
	otherFolder.ID = "m3-other"
	setFolder(t, w, otherFolder)
	waiter, err := w.Modify(func(cfg *config.Configuration) {
		cfg.Options.ProgressUpdateIntervalS = 1
		cfg.Options.TempIndexMinBlocks = 0
	})
	must(t, err)
	waiter.Wait()

	peerCfg := w.RawCopy()
	for i := range peerCfg.Folders {
		// Each model must own its own independent test filesystem.
		peerCfg.Folders[i].Path = newFolderConfig().Path
	}
	peerW := config.Wrap("", peerCfg, device1, events.NoopLogger)
	go peerW.Serve(ctx)

	receiver := setupModel(t, w)
	defer cleanupModel(receiver)
	sender := newModel(t, peerW, device1, nil)
	sender.ServeBackground()
	defer cleanupModel(sender)
	<-sender.started
	sender.ScanFolders()

	type tcpPair struct {
		socket net.Conn
		local  protocol.Connection
		remote protocol.Connection
	}
	var pairs []tcpPair
	defer func() {
		for _, p := range pairs {
			_ = p.socket.Close()
		}
	}()
	wait := func(what string, predicate func() bool) {
		t.Helper()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for !predicate() {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s", what)
			}
		}
	}
	connect := func(id string) tcpPair {
		t.Helper()
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		must(t, err)
		defer listener.Close()
		a, err := (&net.Dialer{}).DialContext(ctx, "tcp4", listener.Addr().String())
		must(t, err)
		t.Cleanup(func() { a.Close() })
		b, err := listener.Accept()
		must(t, err)
		t.Cleanup(func() { b.Close() })
		localInfo := new(protocolmocks.ConnectionInfo)
		localInfo.ConnectionIDReturns(id + "-receiver")
		remoteInfo := new(protocolmocks.ConnectionInfo)
		remoteInfo.ConnectionIDReturns(id + "-sender")
		p := tcpPair{
			socket: a,
			local:  protocol.NewConnection(device1, a, a, a, receiver, localInfo, protocol.CompressionNever, protocol.NewKeyGenerator()),
			remote: protocol.NewConnection(myID, b, b, b, sender, remoteInfo, protocol.CompressionNever, protocol.NewKeyGenerator()),
		}
		if !p.local.Statistics().StartedAt.IsZero() || !p.remote.Statistics().StartedAt.IsZero() {
			t.Fatal("unstarted connection reported a start time")
		}
		pairs = append(pairs, p)
		receiver.AddConnection(p.local, protocol.Hello{})
		sender.AddConnection(p.remote, protocol.Hello{})
		return p
	}

	primary := connect("primary")
	wait("initial primary subscription", func() bool {
		p := sender.progressEmitter
		p.mut.Lock()
		defer p.mut.Unlock()
		return p.connections[myID] == primary.remote && len(p.foldersByConns[myID]) == 2
	})
	secondary := connect("secondary")
	// Deliberately read Statistics concurrently with Start: this exposed a
	// real race in publication of rawConnection.startTime.
	wait("secondary TCP connection started", func() bool {
		return !secondary.local.Statistics().StartedAt.IsZero() && !secondary.remote.Statistics().StartedAt.IsZero()
	})
	secondaryStarted := secondary.local.Statistics().StartedAt

	receiver.mut.RLock()
	incoming := receiver.deviceDownloads[device1]
	receiver.mut.RUnlock()
	if incoming == nil {
		t.Fatal("missing incoming state")
	}

	const size = protocol.MinBlockSize
	version := (protocol.Vector{}).Update(device1.Short())
	file := protocol.FileInfo{
		Name: "image", Size: 2*size + 17, RawBlockSize: size, Version: version,
		Blocks: []protocol.BlockInfo{
			{Size: size, Hash: []byte{1}},
			{Offset: size, Size: size, Hash: []byte{2}},
			{Offset: 2 * size, Size: 17, Hash: []byte{3}},
		},
	}
	register := func(folder string, fi protocol.FileInfo, positions ...int) *sharedPullerState {
		t.Helper()
		state := newSharedPullerState(fi, nil, folder, "", fi.Blocks, nil, false, false, protocol.FileInfo{}, false, false)
		state.startProducer()
		for _, position := range positions {
			if !state.acceptCopy(fi.Blocks[position], pullerNativeOther) {
				t.Fatal(state.failed())
			}
		}
		sender.progressEmitter.Register(state)
		return state
	}
	a := register(firstFolder.ID, file, 0, 2)
	defer func() { sender.progressEmitter.Deregister(a) }()
	b := register(otherFolder.ID, file, 0, 2)
	defer sender.progressEmitter.Deregister(b)

	hasExact := func(folder string, v protocol.Vector) bool {
		return incoming.GetBlockCounts(folder)[file.Name] == 2 &&
			incoming.Has(folder, file.Name, v, 0) &&
			!incoming.Has(folder, file.Name, v, 1) &&
			incoming.Has(folder, file.Name, v, 2)
	}
	wait("initial full progress", func() bool {
		return hasExact(firstFolder.ID, version) && hasExact(otherFolder.ID, version)
	})
	comp, err := receiver.Completion(device1, firstFolder.ID)
	must(t, err)
	if !comp.NeedBytesEstimated || comp.Map()["needBytesEstimated"] != true {
		t.Fatal("remote progress with a short tail must be marked estimated")
	}
	aggregate, err := receiver.Completion(device1, "")
	must(t, err)
	if !aggregate.NeedBytesEstimated {
		t.Fatal("aggregate lost the estimate marker")
	}
	local, err := receiver.Completion(myID, firstFolder.ID)
	must(t, err)
	if local.NeedBytesEstimated {
		t.Fatal("local completion must not be marked as remote estimate")
	}

	subscribed := func(folder string) bool {
		p := sender.progressEmitter
		p.mut.Lock()
		defer p.mut.Unlock()
		return slices.Contains(p.foldersByConns[myID], folder)
	}
	assertPrimary := func() {
		t.Helper()
		receiver.mut.RLock()
		same := receiver.deviceDownloads[device1] == incoming && receiver.connections[primary.local.ConnectionID()] == primary.local
		receiver.mut.RUnlock()
		if !same || !hasExact(otherFolder.ID, version) {
			t.Fatal("other folder or original connection was lost")
		}
	}
	for _, mode := range []string{"pause", "unshare", "remove"} {
		switch mode {
		case "pause":
			pauseFolder(t, w, firstFolder.ID, true)
		case "unshare":
			changed := firstFolder
			changed.Devices = nil
			setFolder(t, w, changed)
		case "remove":
			cfg := w.RawCopy()
			cfg.Folders = slices.DeleteFunc(cfg.Folders, func(f config.FolderConfiguration) bool { return f.ID == firstFolder.ID })
			replace(t, w, cfg)
		}
		wait(mode+" invalidation and ClusterConfig", func() bool {
			return len(incoming.GetBlockCounts(firstFolder.ID)) == 0 && !subscribed(firstFolder.ID)
		})
		assertPrimary()
		// A late message on the still-live primary must not recreate state.
		late := &protocol.DownloadProgress{Folder: firstFolder.ID, Updates: []protocol.FileDownloadProgressUpdate{{
			Name: file.Name, Version: version, UpdateType: protocol.FileDownloadProgressUpdateTypeAppend,
			BlockSize: size, BlockIndexes: []int{1},
		}}}
		must(t, receiver.DownloadProgress(primary.local, late))
		if len(incoming.GetBlockCounts(firstFolder.ID)) != 0 {
			t.Fatalf("%s accepted stale progress", mode)
		}
		if mode == "pause" {
			// The old attempt ended while the receiver was paused. The
			// receiver must not retain its old positions, even when the
			// next attempt has the very same version.
			sender.progressEmitter.Deregister(a)
			setFolder(t, w, firstFolder)
			wait("empty attempt after resume", func() bool {
				p := sender.progressEmitter
				p.mut.Lock()
				defer p.mut.Unlock()
				_, pending := p.lastUI[progressKey{firstFolder.ID, file.Name}]
				return !pending && p.sendCancel == nil && slices.Contains(p.foldersByConns[myID], firstFolder.ID) && len(incoming.GetBlockCounts(firstFolder.ID)) == 0
			})
			assertPrimary()
			a = register(firstFolder.ID, file, 2)
			wait("short tail is the only available position", func() bool {
				return incoming.GetBlockCounts(firstFolder.ID)[file.Name] == 1 &&
					!incoming.Has(firstFolder.ID, file.Name, version, 0) &&
					!incoming.Has(firstFolder.ID, file.Name, version, 1) &&
					incoming.Has(firstFolder.ID, file.Name, version, 2)
			})
			comp, err := receiver.Completion(device1, firstFolder.ID)
			must(t, err)
			if !comp.NeedBytesEstimated || incoming.BytesDownloaded(firstFolder.ID) != size {
				t.Fatal("a 17-byte remote tail is a nominal-block estimate, not exact bytes")
			}
			assertPrimary()
			sender.progressEmitter.Deregister(a)
			a = register(firstFolder.ID, file, 0, 2)
			t.Log("pause: empty attempt and isolated short-tail replay PASS")
		} else {
			setFolder(t, w, firstFolder)
		}
		wait(mode+" full replay without reconnect", func() bool {
			return subscribed(firstFolder.ID) && hasExact(firstFolder.ID, version)
		})
		assertPrimary()
		t.Logf("%s: scoped invalidation and full replay PASS", mode)
	}

	// Change the version before promotion. Exact block positions and version
	// must survive a real primary disconnect and replay on the second TCP link.
	file.Version = version.Copy().Update(device1.Short())
	next := register(firstFolder.ID, file, 0, 2)
	defer sender.progressEmitter.Deregister(next)
	wait("replacement version", func() bool {
		return hasExact(firstFolder.ID, file.Version) && !incoming.Has(firstFolder.ID, file.Name, version, 0)
	})
	must(t, primary.socket.Close())
	wait("secondary promoted and complete replay", func() bool {
		receiver.mut.RLock()
		handler, ok := receiver.getIndexHandlerRLocked(secondary.local)
		same := receiver.deviceDownloads[device1] == incoming
		receiver.mut.RUnlock()
		p := sender.progressEmitter
		p.mut.Lock()
		promoted := p.connections[myID] == secondary.remote
		p.mut.Unlock()
		return ok && handler != nil && same && promoted &&
			hasExact(firstFolder.ID, file.Version) && hasExact(otherFolder.ID, version)
	})
	if incoming.Has(firstFolder.ID, file.Name, version, 0) {
		t.Fatal("promotion replayed a superseded version")
	}
	if !secondary.local.Statistics().StartedAt.Equal(secondaryStarted) {
		t.Fatal("promotion changed the existing connection's start time")
	}
	t.Log("TCP primary promotion: exact replay PASS")
	must(t, secondary.socket.Close())
	wait("TCP connections closed", func() bool {
		receiver.mut.RLock()
		defer receiver.mut.RUnlock()
		return len(receiver.deviceConnIDs[device1]) == 0
	})
}
