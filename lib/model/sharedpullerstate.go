// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/adler32"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/syncthing/syncthing/internal/protoutil"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

// A sharedPullerState is kept for each file that is being synced and is kept
// updated along the way.
type sharedPullerState struct {
	// Immutable, does not require locking
	file          protocol.FileInfo // The new file (desired end state)
	fs            fs.Filesystem
	folder        string
	tempName      string
	realName      string
	reused        int // Number of blocks reused from temporary file
	ignorePerms   bool
	hasCurFile    bool              // Whether curFile is set
	curFile       protocol.FileInfo // The file as it exists now in our database
	curFileBlocks map[string]int    // block hash to index in curFile
	sparse        bool
	created       time.Time
	fsync         bool
	collectWeak   bool
	fileCtx       context.Context
	fileCancel    context.CancelFunc
	attemptID     uint64

	verifyGeneration bool // check target and basis before installing a rolling-enabled queued file
	rollingBumped    bool // explicit queue priority, immutable after publication
	rollingLease     *rollingFileLease
	tuning           rollingTuning // immutable after publication of the Finder offer
	checkTempObject  bool          // set for states published by handleFile
	tempInitial      fs.FileInfo
	tempFinal        fs.FileInfo // set by the sole finisher before installation

	rollingInspectTime    time.Duration
	rollingNativeTime     time.Duration
	rollingOpenTime       time.Duration
	rollingCloseTime      time.Duration
	rollingRequestNanos   atomic.Int64
	rollingVerifyNanos    atomic.Int64
	rollingWriteWaitNanos atomic.Int64
	rollingWriteNanos     atomic.Int64

	// Opening may perform slow filesystem operations, never under mut.
	openOnce sync.Once

	// Mutable, must be locked for access
	producerHeld      bool               // copier or its successor still owns work
	netOwners         int                // reserved, queued, waiting or active network tickets
	netBytes          int64              // exact bytes held by network tickets
	positions         []uint8            // 0: free, 1: network-owned, 2: accepted
	rollingTrace      []byte             // optional bounded position diagnostics; protected by mut
	activeRequests    int                // requests actually executing on the network
	rollingActive     bool               // detached producer currently holds the search grant
	rollingOffer      *rollingProducer   // non-nil only while an original producer is registered
	finishQueued      bool               // the last owner has elected the sole finisher
	err               error              // The first error we hit
	rollingCancel     context.CancelFunc // Cancels the optional active shifted-block search
	writer            *lockedWriterAt    // Wraps fd to prevent fd closing at the same time as writing
	copyTotal         int                // Total number of copy actions for the whole job
	pullTotal         int                // Total number of pull actions for the whole job
	copyOrigin        int                // Number of blocks copied from the original file
	copyOriginShifted int                // Subset found at shifted offsets
	copyNeeded        int                // Number of copy actions still pending
	pullNeeded        int                // Number of block pulls still pending
	updated           time.Time          // Time when any of the counters above were last updated
	closing           bool               // Sole finisher is performing filesystem operations
	closed            bool               // True if the file has been finalClosed.
	trailerSize       int64              // Final encrypted trailer; file itself remains immutable
	acceptedBytes     int64              // exact bytes of all accepted positions, including temp reuse
	sources           PullerSourcesV1    // accepted positions classified by source
	available         []int              // Indexes of the blocks that are available in the temporary file
	availableUpdated  time.Time          // Time when list of available blocks was last updated
	weakHashes        []uint32           // locally computed Adler-32 values
	weakComputed      []bool             // distinguishes absent from computed zero
	mut               sync.RWMutex       // Protects the above

	// Also protected by mut.
	tickets map[int]*networkTicket
}

func newSharedPullerState(file protocol.FileInfo, fs fs.Filesystem, folderID, tempName string, blocks []protocol.BlockInfo, reused []int, ignorePerms, hasCurFile bool, curFile protocol.FileInfo, sparse bool, fsync bool) *sharedPullerState {
	// Map the existing blocks by hash to block index in the current file
	blocksMap := make(map[string]int, len(curFile.Blocks))
	for idx, block := range curFile.Blocks {
		blocksMap[string(block.Hash)] = idx
	}

	// Initialize ownership before publication, including fully reused files.
	// Do not do this linear work for the first time under the coordinator lock.
	positions := make([]uint8, len(file.Blocks))
	var acceptedBytes int64
	var reuseErr error
	for _, idx := range reused {
		if idx < 0 || idx >= len(positions) || positions[idx] != 0 {
			reuseErr = fmt.Errorf("invalid or duplicate reused target position: %d", idx)
			break
		}
		size := int64(file.Blocks[idx].Size)
		if size < 0 || size > file.Size-acceptedBytes {
			reuseErr = fmt.Errorf("invalid reused target size at index %d", idx)
			break
		}
		positions[idx] = 2
		acceptedBytes += size
	}
	if reuseErr != nil {
		clear(positions)
		reused = nil
		acceptedBytes = 0
	}
	available := make([]int, len(reused), len(file.Blocks))
	copy(available, reused)

	return &sharedPullerState{
		acceptedBytes:    acceptedBytes,
		positions:        positions,
		err:              reuseErr,
		sources:          PullerSourcesV1{Temp: PullerSource{Blocks: len(reused), Bytes: acceptedBytes}},
		file:             file,
		fs:               fs,
		folder:           folderID,
		tempName:         tempName,
		realName:         file.Name,
		copyTotal:        len(blocks),
		copyNeeded:       len(blocks),
		reused:           len(reused),
		updated:          time.Now(),
		available:        available,
		availableUpdated: time.Now(),
		ignorePerms:      ignorePerms,
		hasCurFile:       hasCurFile,
		curFile:          curFile,
		curFileBlocks:    blocksMap,
		sparse:           sparse,
		fsync:            fsync,
		created:          time.Now(),
	}
}

// PullerSource counts accepted target positions, not candidate reads.
type PullerSource struct {
	Blocks int   `json:"blocks"`
	Bytes  int64 `json:"bytes"`
}

// PullerSourcesV1 adds exact source accounting without changing the existing
// download-progress fields or the protocol sent to remote devices.
type PullerSourcesV1 struct {
	Temp          PullerSource `json:"temp"`
	NativeOrigin  PullerSource `json:"nativeOrigin"`
	NativeOther   PullerSource `json:"nativeOther"`
	Zero          PullerSource `json:"zero"`
	FinderSame    PullerSource `json:"finderSame"`
	FinderShifted PullerSource `json:"finderShifted"`
	Network       PullerSource `json:"network"`
}

type pullerSource uint8

const (
	pullerNativeOrigin pullerSource = iota
	pullerNativeOther
	pullerZero
	pullerFinderSame
	pullerFinderShifted
	pullerNetwork
)

// A momentary state representing the progress of the puller
type PullerProgress struct {
	Total                   int             `json:"total"`
	Reused                  int             `json:"reused"`
	CopiedFromOrigin        int             `json:"copiedFromOrigin"`
	CopiedFromOriginShifted int             `json:"copiedFromOriginShifted"`
	CopiedFromElsewhere     int             `json:"copiedFromElsewhere"`
	Pulled                  int             `json:"pulled"`
	Pulling                 int             `json:"pulling"`
	BytesDone               int64           `json:"bytesDone"`
	BytesTotal              int64           `json:"bytesTotal"`
	SourcesV1               PullerSourcesV1 `json:"sourcesV1"`
	PendingBytes            int64           `json:"pendingBytes"`
	ActiveRequests          int             `json:"activeRequests"`
	Phase                   string          `json:"phase"`
}

// lockedWriterAt adds a lock to protect from closing the fd at the same time as writing.
// WriteAt() is goroutine safe by itself, but not against for example Close().
type lockedWriterAt struct {
	mut   sync.RWMutex
	fd    fs.File
	lease *rollingFileLease
	ctx   context.Context
}

// WriteAt itself is goroutine safe, thus just needs to acquire a read-lock to
// prevent closing concurrently (see SyncClose).
func (w *lockedWriterAt) WriteAt(p []byte, off int64) (n int, err error) {
	if w.lease != nil {
		unlock, err := w.lease.lockIO(w.ctx)
		if err != nil {
			return 0, err
		}
		defer unlock()
	}
	w.mut.RLock()
	defer w.mut.RUnlock()
	if w.lease != nil {
		if err := w.ctx.Err(); err != nil {
			return 0, err
		}
	}
	return w.fd.WriteAt(p, off)
}

// writeBeforeDeadline acquires the writer lock before checking the optional
// search context. Once admitted, a write is never interrupted by its deadline.
// The caller distinguishes an unstarted optional write from a failed write.
func (w *lockedWriterAt) writeBeforeDeadline(ctx context.Context, p []byte, off int64) (started bool, err error) {
	unlock, err := w.lease.lockIO(ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	w.mut.RLock()
	defer w.mut.RUnlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return false, context.DeadlineExceeded
	}
	return true, writeExactAt(w.fd, p, off)
}

// SyncClose ensures that no more writes are happening before going ahead and
// syncing and closing the fd, thus needs to acquire a write-lock.
func (w *lockedWriterAt) SyncClose(fsync bool) error {
	unlock, err := w.lease.lockIO(context.Background())
	if err != nil {
		return err
	}
	defer unlock()
	w.mut.Lock()
	defer w.mut.Unlock()
	var syncErr error
	if fsync {
		if err := w.fd.Sync(); err != nil {
			syncErr = fmt.Errorf("sync temporary file: %w", err)
		}
	}
	// Always close the descriptor, including after a failed Sync.
	// Preserve both errors when the requested durability barrier fails.
	return errors.Join(syncErr, w.fd.Close())
}

// tempFile returns the fd for the temporary file, reusing an open fd
// or creating the file as necessary.
func (s *sharedPullerState) tempFile() (*lockedWriterAt, error) {
	s.mut.RLock()
	err := s.err
	closing := s.closing || s.closed
	s.mut.RUnlock()
	if err != nil {
		return nil, err
	}
	if closing {
		return nil, errors.New("temporary file already closing or closed")
	}

	s.openOnce.Do(s.openWriter)

	s.mut.RLock()
	defer s.mut.RUnlock()
	if s.err != nil {
		return nil, s.err
	}
	if s.closing || s.closed {
		return nil, errors.New("temporary file already closing or closed")
	}
	return s.writer, nil
}

// openWriter is called only via openOnce by a live owner or the finisher.
// Publish even if another worker failed during the open: the finisher must
// still close the descriptor. No filesystem operation holds the state lock.
func (s *sharedPullerState) openWriter() {
	started := time.Now()
	defer func() { s.rollingOpenTime = time.Since(started) }()
	if s.failed() != nil {
		return
	}
	unlock, err := s.rollingLease.lockIO(s.workContext(context.Background()))
	if err != nil {
		s.fail(err)
		return
	}
	defer unlock()
	var writer *lockedWriterAt
	err = inWritableDir(func(string) error {
		var err error
		writer, err = s.prepareWriter()
		return err
	}, s.fs, s.tempName, s.ignorePerms)

	s.mut.Lock()
	s.writer = writer
	s.mut.Unlock()
	s.fail(err)
}

// Match an on-disk path against a snapshot from an open descriptor.
// This is a detection barrier, not a lock against external writes/renames.
func checkTempSnapshot(ffs fs.Filesystem, path string, expected fs.FileInfo) error {
	if expected == nil {
		return errors.New("missing temporary file identity")
	}
	current, err := ffs.Lstat(path)
	if err != nil {
		return err
	}
	if !sameTempSnapshot(ffs, expected, current) {
		return errors.New("temporary file identity or metadata changed")
	}
	return nil
}

func sameTempSnapshot(ffs fs.Filesystem, expected, current fs.FileInfo) bool {
	expected = fs.PhysicalFileInfo(expected)
	current = fs.PhysicalFileInfo(current)
	return expected != nil && current != nil && current.IsRegular() &&
		ffs.SameFile(expected, current) && expected.Size() == current.Size() &&
		expected.ModTime().Equal(current.ModTime())
}

func (s *sharedPullerState) prepareWriter() (*lockedWriterAt, error) {
	// The permissions to use for the temporary file should be those of the
	// final file, except we need user read & write at minimum. The
	// permissions will be set to the final value later, but in the meantime
	// we don't want to have a temporary file with looser permissions than
	// the final outcome.
	mode := fs.FileMode(s.file.Permissions) | 0o600
	if s.ignorePerms {
		// When ignorePerms is set we use a very permissive mode and let the
		// system umask filter it.
		mode = 0o666
	}

	// Attempt to create the temp file
	// RDWR because of issue #2994.
	flags := fs.OptReadWrite
	if s.checkTempObject && s.reused > 0 {
		if err := checkTempSnapshot(s.fs, s.tempName, s.tempInitial); err != nil {
			return nil, fmt.Errorf("checking reused temp before open: %w", err)
		}
	}
	if s.reused == 0 {
		flags |= fs.OptCreate | fs.OptExclusive
	} else if !s.ignorePerms {
		// With sufficiently bad luck when exiting or crashing, we may have
		// had time to chmod the temp file to read only state but not yet
		// moved it to its final name. This leaves us with a read only temp
		// file that we're going to try to reuse. To handle that, we need to
		// make sure we have write permissions on the file before opening it.
		//
		// When ignorePerms is set we trust that the permissions are fine
		// already and make no modification, as we would otherwise override
		// what the umask dictates.

		if err := s.fs.Chmod(s.tempName, mode); err != nil {
			return nil, fmt.Errorf("setting perms on temp file: %w", err)
		}
	}
	fd, err := s.fs.OpenFile(s.tempName, flags, mode)
	if err != nil {
		return nil, fmt.Errorf("opening temp file: %w", err)
	}

	if s.checkTempObject && s.reused > 0 {
		info, err := fd.Stat()
		if err == nil && !sameTempSnapshot(s.fs, s.tempInitial, info) {
			err = errors.New("opened temp differs from hashed file")
		}
		if err == nil {
			err = checkTempSnapshot(s.fs, s.tempName, s.tempInitial)
		}
		if err != nil {
			return nil, errors.Join(err, fd.Close())
		}
	}

	// Hide the temporary file
	s.fs.Hide(s.tempName)

	// Don't truncate symlink files, as their contents represent the target.
	if !s.file.IsSymlink() {
		size := s.file.Size
		if len(s.file.Encrypted) > 0 {
			size += encryptionTrailerSize(s.file)
		}
		// Sparse skips require a successfully prepared file. Without sparse
		// allocation, shrink a reused temp if it has an obsolete tail, but
		// never extend it here: missing blocks still need to be written.
		if s.sparse {
			err = fd.Truncate(size)
		} else if s.reused > 0 {
			var info fs.FileInfo
			info, err = fd.Stat()
			if err == nil && info.Size() > size {
				err = fd.Truncate(size)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("preparing temp file size: %w", errors.Join(err, fd.Close()))
		}
	}

	// Same fd will be used by all writers
	return &lockedWriterAt{fd: fd, lease: s.rollingLease, ctx: s.workContext(context.Background())}, nil
}

// bindFileContext runs once before the state is published to any worker.
func (s *sharedPullerState) bindFileContext(parent context.Context, attemptID uint64) {
	s.fileCtx, s.fileCancel = context.WithCancel(parent)
	s.attemptID = attemptID
}

// Standalone state tests may not have an iteration context.
func (s *sharedPullerState) workContext(fallback context.Context) context.Context {
	if s.fileCtx != nil {
		return s.fileCtx
	}
	return fallback
}

func (s *sharedPullerState) stopFileContext() {
	if s.fileCancel != nil {
		s.fileCancel()
	}
}

// fail sets the error on the puller state compose of error, and marks the
// sharedPullerState as failed. Is a no-op when called on an already failed state.
func (s *sharedPullerState) fail(err error) {
	if err == nil {
		return
	}
	s.mut.Lock()
	if s.err != nil {
		s.mut.Unlock()
		return
	}
	s.err = err
	cancel := s.rollingCancel
	s.mut.Unlock()
	s.stopFileContext()
	if cancel != nil {
		cancel()
	}
}

func (s *sharedPullerState) failed() error {
	s.mut.RLock()
	err := s.err
	s.mut.RUnlock()

	return err
}

// inheritWeakHints copies only missing hints from a matching ordered block
// list. No new local computation is claimed, and neither input is mutated.
func inheritWeakHints(dst, src protocol.FileInfo) protocol.FileInfo {
	if dst.Type != protocol.FileInfoTypeFile || src.Type != protocol.FileInfoTypeFile ||
		dst.IsDeleted() || src.IsDeleted() || dst.IsInvalid() || src.IsInvalid() ||
		len(dst.Encrypted) != 0 || len(src.Encrypted) != 0 ||
		dst.Size != src.Size || dst.BlockSize() != src.BlockSize() ||
		len(dst.Blocks) != len(src.Blocks) || !hasMissingWeakHashes(dst.Blocks) {
		return dst
	}
	var offset int64
	for i, b := range dst.Blocks {
		s := src.Blocks[i]
		if b.Size != s.Size || b.Size < 0 || int64(b.Size) > dst.Size-offset ||
			(b.Offset != 0 && b.Offset != offset) || (s.Offset != 0 && s.Offset != offset) ||
			!slices.Equal(b.Hash, s.Hash) {
			return dst
		}
		offset += int64(b.Size)
	}
	if offset != dst.Size {
		return dst
	}
	dst.Blocks = slices.Clone(dst.Blocks)
	for i, b := range dst.Blocks {
		if b.Size > 0 && b.WeakHash == 0 && src.Blocks[i].WeakHash != 0 {
			dst.Blocks[i].WeakHash = src.Blocks[i].WeakHash
			dst.Blocks[i].WeakHashLocal = false
		}
	}
	return dst
}

// hasMissingWeakHashes avoids allocating receiver collection state for rich lists.
func hasMissingWeakHashes(blocks []protocol.BlockInfo) bool {
	for _, block := range blocks {
		if block.Size > 0 && block.WeakHash == 0 {
			return true
		}
	}
	return false
}

// finishedFile is used after successful finalClose, never to publish partial files.
func (s *sharedPullerState) finishedFile() protocol.FileInfo {
	s.mut.RLock()
	defer s.mut.RUnlock()
	file := s.file
	if s.trailerSize > 0 {
		file.Size += s.trailerSize
		file.EncryptionTrailerSize = int(s.trailerSize)
	}
	if !s.collectWeak {
		return file
	}
	file.Blocks = slices.Clone(file.Blocks)
	for i := range file.Blocks {
		if s.weakComputed[i] {
			file.Blocks[i].WeakHash = s.weakHashes[i]
			file.Blocks[i].WeakHashLocal = true
		}
	}
	return file
}

// Each reservation is bound to one immutable target position and attempt.
type networkTicket struct {
	*sharedPullerState
	attemptID uint64
	index     int
	block     protocol.BlockInfo
	running   bool // protected by the owner's mut
}

type pullResult struct {
	ok           bool
	source       pullerSource
	weak         uint32
	weakComputed bool
}

func (s *sharedPullerState) verifiedPullResult(block protocol.BlockInfo, buf []byte) pullResult {
	return s.verifiedBlockResult(block, buf, pullerNetwork)
}

// The signature is only a scalar result until the corresponding position
// is accepted under mut. The verified buffer need not be retained.
func (s *sharedPullerState) verifiedBlockResult(block protocol.BlockInfo, buf []byte, source pullerSource) pullResult {
	result := pullResult{ok: true, source: source}
	if s.collectWeak && block.WeakHash == 0 && block.Size > 0 && len(buf) == block.Size {
		result.weak = adler32.Checksum(buf)
		result.weakComputed = true
	}
	return result
}

func (s *sharedPullerState) zeroPullResult(block protocol.BlockInfo) pullResult {
	result := pullResult{ok: true, source: pullerZero}
	if s.collectWeak && block.WeakHash == 0 && block.IsEmpty() && block.Size > 0 {
		result.weak = uint32(block.Size%65521)<<16 | 1
		result.weakComputed = true
	}
	return result
}

// Called under mut. Constructed states already have their position map.
// Keep the fallback for internal states created without the constructor.
// Never infer acceptance from counters or from a weak hash.
func (s *sharedPullerState) targetIndexLocked(block protocol.BlockInfo) (int, error) {
	if s.positions == nil {
		positions := make([]uint8, len(s.file.Blocks))
		for _, idx := range s.available {
			if idx < 0 || idx >= len(positions) || positions[idx] != 0 {
				return 0, errors.New("invalid reused target position")
			}
			positions[idx] = 2
		}
		s.positions = positions
	}
	width := int64(s.file.BlockSize())
	if width <= 0 || block.Offset < 0 || block.Size < 0 {
		return 0, errors.New("invalid target block geometry")
	}
	idx := block.Offset / width
	if idx >= int64(len(s.file.Blocks)) {
		return 0, errors.New("target position out of range")
	}
	target := s.file.Blocks[idx]
	if target.Offset != block.Offset || target.Size != block.Size || !slices.Equal(target.Hash, block.Hash) ||
		block.Offset > s.file.Size || int64(block.Size) > s.file.Size-block.Offset {
		return 0, errors.New("target block descriptor mismatch")
	}
	return int(idx), nil
}

func (s *sharedPullerState) markFailureLocked(err error) bool {
	if err == nil || s.err != nil {
		return false
	}
	s.err = err
	return true
}

func (s *sharedPullerState) cancelFailedWork() {
	s.mut.RLock()
	cancel := s.rollingCancel
	s.mut.RUnlock()
	s.stopFileContext()
	if cancel != nil {
		cancel()
	}
}

// acceptCopy publishes a verified local write only while the producer still
// owns a healthy file. A failed or duplicate position is never advertised.
func (s *sharedPullerState) acceptCopy(block protocol.BlockInfo, source pullerSource) bool {
	return s.acceptCopyResult(block, pullResult{ok: true, source: source})
}

func (s *sharedPullerState) acceptCopyResult(block protocol.BlockInfo, result pullResult) bool {
	s.mut.Lock()
	if s.err != nil {
		s.mut.Unlock()
		return false
	}
	err := s.workContext(context.Background()).Err()
	idx := 0
	if err == nil {
		idx, err = s.targetIndexLocked(block)
	}
	if err == nil && (!s.producerHeld || s.finishQueued || s.closing || s.closed ||
		s.copyNeeded <= 0 || s.positions[idx] != 0 || !result.ok || result.source >= pullerNetwork ||
		int64(block.Size) > s.file.Size-s.acceptedBytes) {
		err = errors.New("invalid local block acceptance")
	}
	if err != nil {
		changed := s.markFailureLocked(err)
		s.mut.Unlock()
		if changed {
			s.cancelFailedWork()
		}
		return false
	}
	s.acceptWeakLocked(idx, result)
	metric := s.acceptBlockLocked(idx, block, result.source, false)
	s.mut.Unlock()
	metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metric).Add(float64(block.Size))
	return true
}

func (s *sharedPullerState) copyDone(block protocol.BlockInfo) {
	s.acceptCopy(block, pullerNativeOther)
}

// Called under mut after validating the target and its ownership.
func (s *sharedPullerState) acceptWeakLocked(idx int, result pullResult) {
	if result.weakComputed && s.collectWeak && s.file.Blocks[idx].WeakHash == 0 &&
		idx < len(s.weakHashes) && idx < len(s.weakComputed) {
		s.weakHashes[idx] = result.weak
		s.weakComputed[idx] = true
	}
}

// Called only after descriptor, ownership, health and source validation.
func (s *sharedPullerState) acceptBlockLocked(idx int, block protocol.BlockInfo, source pullerSource, network bool) string {
	var tally *PullerSource
	var metric string
	switch source {
	case pullerNativeOrigin:
		tally = &s.sources.NativeOrigin
		s.copyOrigin++
		metric = metricSourceLocalOrigin
	case pullerNativeOther:
		tally = &s.sources.NativeOther
		metric = metricSourceLocalOther
	case pullerZero:
		tally = &s.sources.Zero
		s.copyOrigin++
		metric = metricSourceSkipped
		if network {
			// A ticket used to write zeros did not transfer network data.
			s.pullTotal--
			s.copyTotal++
		}
	case pullerFinderSame:
		tally = &s.sources.FinderSame
		s.copyOrigin++
		metric = metricSourceLocalOrigin
	case pullerFinderShifted:
		tally = &s.sources.FinderShifted
		s.copyOrigin++
		s.copyOriginShifted++
		metric = metricSourceLocalShifted
	case pullerNetwork:
		tally = &s.sources.Network
		metric = metricSourceNetwork
	default:
		panic("bug: unknown accepted block source")
	}
	tally.Blocks++
	tally.Bytes += int64(block.Size)
	if network {
		s.pullNeeded--
	} else {
		s.copyNeeded--
	}
	s.positions[idx] = 2
	if s.rollingTrace != nil {
		s.rollingTrace[idx] = s.rollingTrace[idx]&0xf0 | byte(source+2)
	}
	s.acceptedBytes += int64(block.Size)
	s.rollingLease.accepted(int64(block.Size))
	s.updated = time.Now()
	s.available = append(s.available, idx)
	s.availableUpdated = s.updated
	return metric
}

func (s *sharedPullerState) copiedFromOrigin(bytes int) {
	s.mut.Lock()
	s.copyOrigin++
	s.updated = time.Now()
	s.mut.Unlock()
	metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metricSourceLocalOrigin).Add(float64(bytes))
}

func (s *sharedPullerState) copiedFromOriginShifted(bytes int) {
	s.mut.Lock()
	s.copyOrigin++
	s.copyOriginShifted++
	s.updated = time.Now()
	s.mut.Unlock()
	metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metricSourceLocalShifted).Add(float64(bytes))
}

func (s *sharedPullerState) copiedFromElsewhere(bytes int) {
	metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metricSourceLocalOther).Add(float64(bytes))
}

func (s *sharedPullerState) skippedSparseBlock(bytes int) {
	// pretend we copied it, historical
	s.mut.Lock()
	s.copyOrigin++
	s.updated = time.Now()
	s.mut.Unlock()
	metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metricSourceSkipped).Add(float64(bytes))
}

// reserveTicket transfers one pending position before it can enter the
// channel. It may also be called with the coordinator lock held (G -> S).
func (s *sharedPullerState) reserveTicket(ctx context.Context, block protocol.BlockInfo) (*networkTicket, error) {
	s.mut.Lock()
	defer s.mut.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.producerHeld || s.finishQueued || s.closing || s.closed || s.copyNeeded <= 0 {
		return nil, errors.New("cannot reserve network ticket without producer")
	}
	idx, err := s.targetIndexLocked(block)
	if err != nil {
		return nil, err
	}
	if s.positions[idx] != 0 {
		return nil, errors.New("target position already owned or accepted")
	}
	ticket := &networkTicket{sharedPullerState: s, attemptID: s.attemptID, index: idx, block: s.file.Blocks[idx]}
	if s.tickets == nil {
		s.tickets = make(map[int]*networkTicket)
	}
	s.tickets[idx] = ticket
	s.positions[idx] = 1
	s.netOwners++
	s.netBytes += int64(block.Size)
	s.copyTotal--
	s.copyNeeded--
	s.pullTotal++
	s.pullNeeded++
	s.updated = time.Now()
	return ticket, nil
}

// beginTicket gives one consumer the right to perform I/O. A duplicate or
// stale delivery must not access the writer or retire the live ticket.
// A failed file still admits its reserved consumer for orderly retirement.
func (s *sharedPullerState) beginTicket(ticket *networkTicket) bool {
	s.mut.Lock()
	defer s.mut.Unlock()
	if ticket == nil || ticket.sharedPullerState != s || ticket.attemptID != s.attemptID ||
		s.tickets[ticket.index] != ticket || ticket.running {
		return false
	}
	ticket.running = true
	return true
}

// startProducer is called before publishing a new state to the copier.
func (s *sharedPullerState) startProducer() {
	s.mut.Lock()
	defer s.mut.Unlock()
	if s.producerHeld || s.netOwners != 0 || s.finishQueued || s.closing || s.closed {
		panic("bug: starting an already owned pull state")
	}
	s.producerHeld = true
}

// armFinishLocked elects exactly one finisher. An error cannot bypass live
// ownership. Counters describe progress, not ownership of the open file.
func (s *sharedPullerState) armFinishLocked() bool {
	if s.producerHeld || s.netOwners != 0 || s.finishQueued {
		return false
	}
	if s.err == nil && (s.copyNeeded != 0 || s.pullNeeded != 0) {
		// There are no live owners left to cancel.
		s.err = errors.New("incomplete file after releasing all pull owners")
	}
	s.finishQueued = true
	return true
}

func (s *sharedPullerState) releaseProducer() bool {
	s.mut.Lock()
	defer s.mut.Unlock()
	if !s.producerHeld {
		panic("bug: releasing an unowned producer")
	}
	s.producerHeld = false
	return s.armFinishLocked()
}

// completeTicket is the single epilogue after all I/O and limiter Give.
// Acceptance and retirement are one transition under S; the coordinator
// and finisher are notified only after S is released.
func (s *sharedPullerState) completeTicket(ctx context.Context, ticket *networkTicket, result pullResult) bool {
	s.mut.Lock()
	if ticket == nil || ticket.sharedPullerState != s || ticket.attemptID != s.attemptID || s.tickets[ticket.index] != ticket {
		changed := s.markFailureLocked(errors.New("invalid or retired network ticket"))
		s.mut.Unlock()
		if changed {
			s.cancelFailedWork()
		}
		return false
	}
	var err error
	var metric string
	if s.err == nil {
		err = s.workContext(ctx).Err()
		if err == nil {
			idx, indexErr := s.targetIndexLocked(ticket.block)
			if indexErr != nil {
				err = indexErr
			} else if idx != ticket.index || s.positions[idx] != 1 || !ticket.running || !result.ok ||
				(result.source != pullerNetwork && result.source != pullerZero) ||
				(result.source == pullerZero && ticket.block.Size != 0 && !ticket.block.IsEmpty()) ||
				int64(ticket.block.Size) > s.file.Size-s.acceptedBytes {
				err = errors.New("invalid network ticket result")
			}
		}
	}
	changed := s.markFailureLocked(err)
	if s.err == nil {
		s.acceptWeakLocked(ticket.index, result)
		metric = s.acceptBlockLocked(ticket.index, ticket.block, result.source, true)
	} else {
		// Failed bytes remain unaccepted. Return them to the incomplete
		// copy balance without publishing any additional position.
		s.positions[ticket.index] = 0
		s.pullNeeded--
		s.pullTotal--
		s.copyNeeded++
		s.copyTotal++
	}
	delete(s.tickets, ticket.index)
	s.netOwners--
	s.netBytes -= int64(ticket.block.Size)
	s.updated = time.Now()
	var notify *rollingProducer
	if s.netOwners == 0 {
		notify = s.rollingOffer
	}
	ready := s.armFinishLocked()
	s.mut.Unlock()
	if changed {
		s.cancelFailedWork()
	}
	if metric != "" {
		metricFolderProcessedBytesTotal.WithLabelValues(s.folder, metric).Add(float64(ticket.block.Size))
	}
	if notify != nil {
		notify.iter.coord.changed()
	}
	return ready
}

// validateAcceptedBlocks is a final, linear verification of the accepted
// positions, independent of progress counters. A duplicate position must
// never hide a missing position, including when the temporary file is sparse.
func validateAcceptedBlocks(file protocol.FileInfo, available []int) error {
	if file.Size < 0 || len(available) != len(file.Blocks) {
		return errors.New("incomplete accepted block list")
	}
	seen := make([]bool, len(file.Blocks))
	for _, idx := range available {
		if idx < 0 || idx >= len(seen) || seen[idx] {
			return fmt.Errorf("invalid or duplicate accepted block index: %d", idx)
		}
		seen[idx] = true
	}
	return validateTargetGeometry(file)
}

func validateTargetGeometry(file protocol.FileInfo) error {
	if file.Size < 0 {
		return errors.New("negative target size")
	}
	var offset int64
	width := int64(file.BlockSize())
	for i, block := range file.Blocks {
		size := int64(block.Size)
		remaining := file.Size - offset
		if block.Offset != offset || size < 0 || size > remaining ||
			size != min(width, remaining) || (size == 0 && (i != 0 || len(file.Blocks) != 1)) {
			return fmt.Errorf("invalid accepted block geometry at index %d", i)
		}
		offset += size
	}
	if offset != file.Size {
		return fmt.Errorf("accepted bytes mismatch: %d != %d", offset, file.Size)
	}
	return nil
}

// finalClose atomically closes and returns closed status of a file. A true
// first return value means the file was closed and should be finished, with
// the error indicating the success or failure of the close. A false first
// return value indicates the file is not ready to be closed, or is already
// closed and should in either case not be finished off now.
func (s *sharedPullerState) finalClose() (bool, error) {
	s.mut.Lock()
	if s.closing || s.closed || s.producerHeld || s.netOwners != 0 {
		// Already closing/closed, or an owner can still access the file.
		s.mut.Unlock()
		return false, nil
	}
	if (s.pullNeeded != 0 || s.copyNeeded != 0) && s.err == nil {
		s.mut.Unlock()
		return false, nil
	}
	s.closing = true
	managed := s.finishQueued
	s.mut.Unlock()
	defer s.stopFileContext()
	s.fail(s.workContext(context.Background()).Err())
	if managed && s.failed() == nil {
		// The last owner has returned; the accepted positions are immutable.
		s.fail(validateAcceptedBlocks(s.file, s.available))
		if s.failed() == nil {
			var count int
			var bytes int64
			for _, source := range []PullerSource{s.sources.Temp, s.sources.NativeOrigin, s.sources.NativeOther, s.sources.Zero, s.sources.FinderSame, s.sources.FinderShifted, s.sources.Network} {
				count += source.Blocks
				bytes += source.Bytes
			}
			if count != len(s.file.Blocks) || bytes != s.file.Size || s.acceptedBytes != bytes || s.netBytes != 0 || len(s.tickets) != 0 {
				s.fail(errors.New("accepted source or ticket balance mismatch"))
			}
		}
	}

	// The sole finisher may need to create an empty or fully reused temp.
	// Do waits for an in-progress open without holding the state lock.
	s.openOnce.Do(s.openWriter)
	s.mut.RLock()
	writer := s.writer
	s.mut.RUnlock()

	var trailerSize int64
	if writer != nil {
		if s.failed() == nil {
			if len(s.file.Encrypted) > 0 {
				size, err := writeEncryptionTrailer(s.file, writer)
				s.fail(err)
				if err == nil {
					trailerSize = size
				}
			} else if !s.file.IsSymlink() {
				// Do not extend a short result and mask a missing write.
				info, err := writer.fd.Stat()
				if err != nil {
					s.fail(fmt.Errorf("stat temp file before close: %w", err))
				} else if info.Size() != s.file.Size {
					s.fail(fmt.Errorf("temp file size mismatch: %d != %d", info.Size(), s.file.Size))
				}
			}
		}
		// Check the actual open descriptor against the path before closing.
		// A Windows filesystem can update mtime at Close, so refresh it
		// afterward, but keep the descriptor's physical identity.
		var opened fs.FileInfo
		if s.checkTempObject && s.failed() == nil {
			info, err := writer.fd.Stat()
			if err == nil {
				opened = fs.PhysicalFileInfo(info)
				pathInfo, pathErr := s.fs.Lstat(s.tempName)
				err = pathErr
				if err == nil && (!pathInfo.IsRegular() || !s.fs.SameFile(opened, fs.PhysicalFileInfo(pathInfo))) {
					err = errors.New("temporary path no longer names the writer")
				}
			}
			s.fail(err)
		}
		closeStart := time.Now()
		s.fail(writer.SyncClose(s.fsync))
		s.rollingCloseTime = time.Since(closeStart)
		if opened != nil && s.failed() == nil {
			info, err := s.fs.Lstat(s.tempName)
			if err == nil {
				info = fs.PhysicalFileInfo(info)
				if !info.IsRegular() || !s.fs.SameFile(opened, info) || info.Size() != opened.Size() {
					err = errors.New("temporary file replaced during close")
				} else {
					s.tempFinal = info
				}
			}
			s.fail(err)
		}
	}

	// Preserve the existing policy of unhiding the temp, even on failure.
	s.fs.Unhide(s.tempName)
	s.fail(s.workContext(context.Background()).Err())

	s.mut.Lock()
	defer s.mut.Unlock()
	s.writer = nil
	s.trailerSize = trailerSize
	s.closed = true
	s.closing = false
	return true, s.err
}

// Returns the size of the written trailer.
func writeEncryptionTrailer(file protocol.FileInfo, writer io.WriterAt) (int64, error) {
	// Here the file is in native format, while encryption happens in
	// wire format (always slashes).
	wireFile := file
	wireFile.Name = osutil.NormalizedFilename(wireFile.Name)

	trailerSize := encryptionTrailerSize(wireFile)
	bs := make([]byte, trailerSize)
	n, err := protoutil.MarshalTo(bs, wireFile.ToWire(false))
	if err != nil {
		return 0, err
	}
	binary.BigEndian.PutUint32(bs[n:], uint32(n)) //nolint:gosec
	bs = bs[:n+4]

	if err := writeExactAt(writer, bs, wireFile.Size); err != nil {
		return 0, err
	}

	return trailerSize, nil
}

func encryptionTrailerSize(file protocol.FileInfo) int64 {
	return int64(proto.Size(file.ToWire(false))) + 4 // XXX: Inefficient
}

// Progress returns the momentarily progress for the puller
func (s *sharedPullerState) Progress() *PullerProgress {
	s.mut.RLock()
	defer s.mut.RUnlock()
	return s.progressLocked()
}

func (s *sharedPullerState) progressLocked() *PullerProgress {
	total := s.reused + s.copyTotal + s.pullTotal
	phase := "copy"
	switch {
	case s.err != nil:
		phase = "failed"
	case s.closing || s.closed || s.finishQueued:
		phase = "finishing"
	case s.rollingActive:
		phase = "finder"
	case s.rollingOffer != nil:
		phase = "offered"
	case s.netOwners > 0:
		phase = "network"
	}
	return &PullerProgress{
		Total:                   total,
		Reused:                  s.reused,
		CopiedFromOrigin:        s.copyOrigin,
		CopiedFromOriginShifted: s.copyOriginShifted,
		CopiedFromElsewhere:     s.copyTotal - s.copyNeeded - s.copyOrigin,
		Pulled:                  s.pullTotal - s.pullNeeded,
		Pulling:                 s.pullNeeded,
		BytesTotal:              s.file.Size,
		BytesDone:               s.acceptedBytes,
		SourcesV1:               s.sources,
		PendingBytes:            s.netBytes,
		ActiveRequests:          s.activeRequests,
		Phase:                   phase,
	}
}

// One immutable view for both UI and BEP, sampled under the same read lock.
// Only the already published append-only prefix is shared.
type pullerTickSnapshot struct {
	folder           string
	file             protocol.FileInfo
	created          time.Time
	attemptID        uint64
	progress         PullerProgress
	available        []int
	availableUpdated time.Time
}

func (s *sharedPullerState) tickSnapshot() pullerTickSnapshot {
	s.mut.RLock()
	defer s.mut.RUnlock()
	return pullerTickSnapshot{
		folder:           s.folder,
		file:             s.file,
		created:          s.created,
		attemptID:        s.attemptID,
		progress:         *s.progressLocked(),
		available:        s.available[:len(s.available):len(s.available)],
		availableUpdated: s.availableUpdated,
	}
}

// Updated returns the time when any of the progress related counters was last updated.
func (s *sharedPullerState) Updated() time.Time {
	s.mut.RLock()
	t := s.updated
	s.mut.RUnlock()
	return t
}

// AvailableUpdated returns the time last time list of available blocks was updated
func (s *sharedPullerState) AvailableUpdated() time.Time {
	s.mut.RLock()
	t := s.availableUpdated
	s.mut.RUnlock()
	return t
}

// Available returns blocks available in the current temporary file
func (s *sharedPullerState) Available() []int {
	blocks, _, _ := s.availableSnapshot()
	return blocks
}

// availableSnapshot publishes one immutable, append-only prefix. Restrict
// capacity so a consumer cannot append into the live backing array.
func (s *sharedPullerState) availableSnapshot() ([]int, time.Time, uint64) {
	s.mut.RLock()
	defer s.mut.RUnlock()
	return s.available[:len(s.available):len(s.available)], s.availableUpdated, s.attemptID
}

func blocksToSize(blocks, blocksInFile, blockSize int, fileSize int64) int64 {
	// The last/only block has somewhere between 1 and blockSize bytes. We do
	// not know whether the smaller block is part of the blocks and use an
	// estimate assuming a random chance that the small block is contained.
	if blocksInFile == 0 {
		return 0
	}
	if fileSize%int64(blockSize) == 0 {
		return int64(blocks) * int64(blockSize)
	}
	return int64(blocks)*int64(blockSize) - (int64(blockSize)-fileSize%int64(blockSize))*int64(blocks)/int64(blocksInFile)
}
