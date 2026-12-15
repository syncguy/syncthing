// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
)

type ProgressEmitter struct {
	cfg                config.Wrapper
	registry           map[string]map[string]*sharedPullerState // folder: name: puller
	interval           time.Duration
	minBlocks          int
	sentDownloadStates map[protocol.DeviceID]*sentDownloadState // States representing what we've sent to the other peer via DownloadProgress messages.
	connections        map[protocol.DeviceID]protocol.Connection
	foldersByConns     map[protocol.DeviceID][]string
	disabled           bool
	evLogger           events.Logger
	mut                sync.Mutex

	timer        *time.Timer
	timerPending bool // Protected by mut; remains true until the tick is processed.
	wake         chan struct{}

	// Only Serve sends messages; other callers change desired state.
	sendCancel     context.CancelFunc
	clearUI        bool
	resetPeers     map[protocol.DeviceID]bool
	pendingForgets map[protocol.DeviceID]map[string][]protocol.FileDownloadProgressUpdate

	// Last published UI values. Attempt identity matters even when the
	// replacement has identical counters and clock timestamps.
	lastUI map[progressKey]progressIdentity
}

type progressKey struct {
	folder string
	name   string
}

type progressIdentity struct {
	attemptID uint64
	created   time.Time
	progress  PullerProgress
}

type progressUpdate struct {
	conn    protocol.Connection
	folder  string
	updates []protocol.FileDownloadProgressUpdate
}

func (p progressUpdate) send(ctx context.Context) {
	p.conn.DownloadProgress(ctx, &protocol.DownloadProgress{Folder: p.folder, Updates: p.updates})
}

// NewProgressEmitter creates a new progress emitter which emits
// DownloadProgress events every interval.
func NewProgressEmitter(cfg config.Wrapper, evLogger events.Logger) *ProgressEmitter {
	t := &ProgressEmitter{
		cfg:                cfg,
		registry:           make(map[string]map[string]*sharedPullerState),
		timer:              time.NewTimer(time.Millisecond),
		timerPending:       true,
		sentDownloadStates: make(map[protocol.DeviceID]*sentDownloadState),
		connections:        make(map[protocol.DeviceID]protocol.Connection),
		foldersByConns:     make(map[protocol.DeviceID][]string),
		evLogger:           evLogger,
		wake:               make(chan struct{}, 1),
		resetPeers:         make(map[protocol.DeviceID]bool),
		pendingForgets:     make(map[protocol.DeviceID]map[string][]protocol.FileDownloadProgressUpdate),
	}

	t.CommitConfiguration(config.Configuration{}, cfg.RawCopy())

	return t
}

// serve starts the progress emitter which starts emitting DownloadProgress
// events as the progress happens.
func (t *ProgressEmitter) Serve(ctx context.Context) error {
	t.cfg.Subscribe(t)
	defer t.cfg.Unsubscribe(t)
	defer t.timer.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Debug("Progress emitter: stopping")
			return nil
		case <-t.timer.C:
		case <-t.wake:
		}

		t.mut.Lock()
		batchCtx, cancel := context.WithCancel(ctx)
		t.sendCancel = cancel
		output, changed, updates := t.tickLocked()
		t.mut.Unlock()

		// UI and BEP publication have one owner. An older Append
		// cannot be sent after the disabling Forget.
		if changed {
			t.evLogger.Log(events.DownloadProgress, output)
			l.Debugf("progress emitter: emitting %#v", output)
		}
		for _, update := range updates {
			if batchCtx.Err() != nil {
				break
			}
			update.send(batchCtx)
		}

		t.mut.Lock()
		if batchCtx.Err() != nil {
			t.rememberInterruptedLocked(updates)
		} else {
			for _, update := range updates {
				select {
				case <-update.conn.Closed():
					t.rememberInterruptedLocked([]progressUpdate{update})
				default:
				}
			}
		}
		t.sendCancel = nil
		cancel()
		t.mut.Unlock()
	}
}

func (t *ProgressEmitter) wakeLocked() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

func (t *ProgressEmitter) interruptLocked() {
	if t.sendCancel != nil {
		t.sendCancel()
	}
	t.wakeLocked()
}

func (t *ProgressEmitter) rememberInterruptedLocked(updates []progressUpdate) {
	for _, update := range updates {
		id := update.conn.DeviceID()
		if t.connections[id] == nil && !t.resetPeers[id] {
			// All connections to this device have closed.
			continue
		}
		// Only folders in this uncertain batch need to be replayed.
		// A connection promotion separately resets the entire peer.
		// Do not retire an unrelated folder on the same live connection.
		if state := t.sentDownloadStates[id]; state != nil {
			for _, file := range state.cleanup(update.folder) {
				t.rememberForgetLocked(id, update.folder, file)
			}
		}
		for _, file := range update.updates {
			// The planned state no longer contains earlier Forget entries.
			// Preserve those as well in case they were not delivered.
			if file.UpdateType == protocol.FileDownloadProgressUpdateTypeForget {
				t.rememberForgetLocked(id, update.folder, file)
			}
		}
	}
}

func (t *ProgressEmitter) rememberForgetLocked(id protocol.DeviceID, folder string, file protocol.FileDownloadProgressUpdate) {
	if t.pendingForgets[id] == nil {
		t.pendingForgets[id] = make(map[string][]protocol.FileDownloadProgressUpdate)
	}
	for _, old := range t.pendingForgets[id][folder] {
		if old.Name == file.Name && old.Version.Equal(file.Version) {
			return
		}
	}
	t.pendingForgets[id][folder] = append(t.pendingForgets[id][folder], file)
}

// tick compares and publishes the exact same snapshot. BEP deltas are
// independent of UI changes (for example, a peer may just have subscribed).
// The caller logs and sends outside the registry lock.
func (t *ProgressEmitter) tick() (map[string]map[string]*PullerProgress, bool, []progressUpdate) {
	t.mut.Lock()
	defer t.mut.Unlock()
	return t.tickLocked()
}

func (t *ProgressEmitter) tickLocked() (map[string]map[string]*PullerProgress, bool, []progressUpdate) {
	var snapshots map[string][]pullerTickSnapshot
	if !t.disabled && !t.clearUI {
		snapshots = t.snapshotsLocked()
	}
	if t.clearUI {
		t.clearUI = false
		if !t.disabled {
			t.wakeLocked()
		}
	}
	current := make(map[progressKey]progressIdentity)
	output := make(map[string]map[string]*PullerProgress)
	changed := false
	for folder, pullers := range snapshots {
		for _, puller := range pullers {
			key := progressKey{folder, puller.file.Name}
			value := progressIdentity{puller.attemptID, puller.created, puller.progress}
			current[key] = value
			if previous, ok := t.lastUI[key]; !ok || previous != value {
				changed = true
			}
			if output[folder] == nil {
				output[folder] = make(map[string]*PullerProgress)
			}
			progress := puller.progress
			output[folder][puller.file.Name] = &progress
		}
	}
	if len(current) != len(t.lastUI) {
		changed = true
	}
	t.lastUI = current
	updates := t.computeSnapshotUpdates(snapshots)
	if !t.disabled && len(current) != 0 {
		t.timer.Reset(t.interval)
		t.timerPending = true
	} else {
		t.timer.Stop()
		t.timerPending = false
	}
	return output, changed, updates
}

func (t *ProgressEmitter) snapshotsLocked() map[string][]pullerTickSnapshot {
	snapshots := make(map[string][]pullerTickSnapshot, len(t.registry))
	for folder, pullers := range t.registry {
		list := make([]pullerTickSnapshot, 0, len(pullers))
		for _, puller := range pullers {
			list = append(list, puller.tickSnapshot())
		}
		snapshots[folder] = list
	}
	return snapshots
}

func (t *ProgressEmitter) computeProgressUpdates() []progressUpdate {
	return t.computeSnapshotUpdates(t.snapshotsLocked())
}

func (t *ProgressEmitter) computeSnapshotUpdates(snapshots map[string][]pullerTickSnapshot) []progressUpdate {
	var progressUpdates []progressUpdate
	for id, conn := range t.connections {
		state, ok := t.sentDownloadStates[id]
		if !ok {
			state = &sentDownloadState{
				folderStates: make(map[string]*sentFolderDownloadState),
			}
			t.sentDownloadStates[id] = state
		}
		// Forget before replay, including when an older peer retained
		// its state across promotion.
		if t.resetPeers[id] {
			for _, folder := range state.folders() {
				for _, file := range state.cleanup(folder) {
					t.rememberForgetLocked(id, folder, file)
				}
			}
			delete(t.resetPeers, id)
		}
		for folder, updates := range t.pendingForgets[id] {
			progressUpdates = append(progressUpdates, progressUpdate{conn, folder, updates})
		}
		delete(t.pendingForgets, id)

		for _, folder := range state.folders() {
			if !slices.Contains(t.foldersByConns[id], folder) {
				if updates := state.cleanup(folder); len(updates) > 0 {
					progressUpdates = append(progressUpdates, progressUpdate{conn, folder, updates})
				}
			}
		}
		for _, folder := range t.foldersByConns[id] {
			pullers := snapshots[folder]
			activePullers := make([]pullerTickSnapshot, 0, len(pullers))
			for _, puller := range pullers {
				if puller.folder != folder || puller.file.IsSymlink() || puller.file.IsDirectory() || len(puller.file.Blocks) <= t.minBlocks {
					continue
				}
				activePullers = append(activePullers, puller)
			}
			if updates := state.update(folder, activePullers); len(updates) > 0 {
				progressUpdates = append(progressUpdates, progressUpdate{conn, folder, updates})
			}
		}
	}
	return progressUpdates
}

// CommitConfiguration implements the config.Committer interface
func (t *ProgressEmitter) CommitConfiguration(_, to config.Configuration) bool {
	t.mut.Lock()
	defer t.mut.Unlock()

	newInterval := time.Duration(to.Options.ProgressUpdateIntervalS) * time.Second
	disabled := newInterval <= 0
	if disabled && !t.disabled {
		t.clearUI = true
		t.timer.Stop()
		t.timerPending = false
	}
	if disabled != t.disabled || (!disabled && newInterval != t.interval) || t.minBlocks != to.Options.TempIndexMinBlocks {
		t.disabled = disabled
		t.minBlocks = to.Options.TempIndexMinBlocks
		if !disabled {
			t.interval = newInterval
		}
		t.interruptLocked()
	}

	return true
}

// Register a puller with the emitter which will start broadcasting pullers
// progress.
func (t *ProgressEmitter) Register(s *sharedPullerState) {
	t.mut.Lock()
	defer t.mut.Unlock()
	l.Debugln("progress emitter: registering", s.folder, s.file.Name)
	// An empty registry between short-lived files does not mean that
	// the scheduled tick (including a final empty snapshot) is obsolete.
	if !t.disabled && !t.timerPending {
		t.timer.Reset(t.interval)
		t.timerPending = true
	}
	if _, ok := t.registry[s.folder]; !ok {
		t.registry[s.folder] = make(map[string]*sharedPullerState)
	}
	t.registry[s.folder][s.file.Name] = s
}

// Deregister a puller which will stop broadcasting pullers state.
func (t *ProgressEmitter) Deregister(s *sharedPullerState) {
	t.mut.Lock()
	defer t.mut.Unlock()

	l.Debugln("progress emitter: deregistering", s.folder, s.file.Name)
	if t.registry[s.folder][s.file.Name] == s {
		delete(t.registry[s.folder], s.file.Name)
		if len(t.registry[s.folder]) == 0 {
			delete(t.registry, s.folder)
		}
	}
}

// BytesCompleted returns the number of bytes completed in the given folder.
func (t *ProgressEmitter) BytesCompleted(folder string) (bytes int64) {
	t.mut.Lock()
	defer t.mut.Unlock()

	if t.disabled {
		return 0
	}
	for _, s := range t.registry[folder] {
		bytes += s.Progress().BytesDone
	}
	l.Debugf("progress emitter: bytes completed for %s: %d", folder, bytes)
	return
}

func (t *ProgressEmitter) String() string {
	return fmt.Sprintf("ProgressEmitter@%p", t)
}

func (t *ProgressEmitter) lenRegistry() int {
	t.mut.Lock()
	defer t.mut.Unlock()
	return t.lenRegistryLocked()
}

func (t *ProgressEmitter) lenRegistryLocked() (out int) {
	for _, pullers := range t.registry {
		out += len(pullers)
	}
	return out
}

func (t *ProgressEmitter) emptyLocked() bool {
	for _, pullers := range t.registry {
		if len(pullers) != 0 {
			return false
		}
	}
	return true
}

func (t *ProgressEmitter) temporaryIndexSubscribe(conn protocol.Connection, folders []string) {
	t.mut.Lock()
	defer t.mut.Unlock()
	id := conn.DeviceID()
	if t.connections[id] == conn && slices.Equal(t.foldersByConns[id], folders) {
		return
	}
	if state := t.sentDownloadStates[id]; state != nil {
		if t.connections[id] != conn {
			t.resetPeers[id] = true
		}
		// Retire removed folders when the subscription changes, not
		// when the next publication happens. A quick unsubscribe and
		// resubscribe can otherwise hide the removal from the emitter.
		// Keep Forget messages until Serve can send them before replay.
		for _, folder := range state.folders() {
			if !slices.Contains(folders, folder) {
				for _, file := range state.cleanup(folder) {
					t.rememberForgetLocked(id, folder, file)
				}
			}
		}
	}
	t.connections[id] = conn
	t.foldersByConns[id] = slices.Clone(folders)
	t.interruptLocked()
}

// Preserve potentially advertised history when other connections remain.
func (t *ProgressEmitter) temporaryIndexUnsubscribe(conn protocol.Connection, preserve ...bool) {
	t.mut.Lock()
	defer t.mut.Unlock()
	id := conn.DeviceID()
	if t.connections[id] != conn {
		return
	}
	delete(t.connections, id)
	delete(t.foldersByConns, id)
	if len(preserve) > 0 && preserve[0] {
		t.resetPeers[id] = true
	} else {
		delete(t.sentDownloadStates, id)
		delete(t.pendingForgets, id)
		delete(t.resetPeers, id)
	}
	t.interruptLocked()
}

func (t *ProgressEmitter) temporaryIndexForgetDevice(id protocol.DeviceID) {
	t.mut.Lock()
	defer t.mut.Unlock()
	if t.connections[id] == nil && t.sentDownloadStates[id] == nil && !t.resetPeers[id] && t.pendingForgets[id] == nil {
		return
	}
	delete(t.connections, id)
	delete(t.foldersByConns, id)
	delete(t.sentDownloadStates, id)
	delete(t.pendingForgets, id)
	delete(t.resetPeers, id)
	t.interruptLocked()
}
