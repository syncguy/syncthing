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
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/weakhash"
)

// Initial laboratory limits, shared by all folders on this process. These
// are deliberately independent of the per-folder activation threshold.
const (
	rollingScanBytes = 64 << 30
	rollingReadBytes = 256 << 30
	rollingSHABytes  = 128 << 30
	rollingMaxHashes = 4096
	rollingDuration  = time.Hour
)

// rollingSearchContext binds the optional search to folder cancellation and
// the first error of this file. Its absolute deadline starts at the grant.
func (s *sharedPullerState) rollingSearchContext(parent context.Context, grantedAt ...time.Time) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(rollingDuration)
	if len(grantedAt) != 0 {
		deadline = grantedAt[0].Add(rollingDuration)
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	s.mut.Lock()
	failed := s.err != nil
	if !failed {
		s.rollingCancel = cancel
	}
	s.mut.Unlock()
	if failed {
		cancel()
	}
	return ctx, func() {
		s.mut.Lock()
		s.rollingCancel = nil
		s.mut.Unlock()
		cancel()
	}
}

// rollingDiagnosticTarget records the actual pending order, without changing it.
type rollingDiagnosticTarget struct {
	offset     int64
	weak       uint32
	candidates int
	tried      int
	outcome    string
	source     int64
}

func rollingDiagnosticReason(err error, fallback string) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return fallback
	}
}

// A previous accepted full block predicts the source of its immediate
// successor. Only retained candidates are eligible, never a new read.
type rollingPrevious struct {
	valid    bool
	src, dst int64
	size     int
}

func preferredRollingCandidate(prev rollingPrevious, target protocol.BlockInfo, offsets []int64, scanEnd int64, width int) int {
	w := int64(width)
	if !prev.valid || w <= 0 || scanEnd < w || prev.size != width || target.Size != width ||
		prev.dst < 0 || prev.dst > math.MaxInt64-w || target.Offset != prev.dst+w ||
		prev.src < 0 || prev.src > scanEnd-w {
		return -1
	}
	predicted := prev.src + w
	if predicted > scanEnd-w {
		return -1
	}
	return slices.Index(offsets, predicted)
}

// candidateIndex visits the preferred entry first, then the unchanged
// historical order without repeating that entry or mutating Finder offsets.
func candidateIndex(rank, preferred int) int {
	if preferred < 0 {
		return rank
	}
	if rank == 0 {
		return preferred
	}
	if rank <= preferred {
		return rank - 1
	}
	return rank
}

// copyShiftedBlocks runs under the coordinator grant (or in an isolated
// scanner test). Return unmatched blocks for the ordinary pull queue.
func (f *sendReceiveFolder) copyShiftedBlocks(ctx context.Context, state copyBlocksState, blocks []protocol.BlockInfo, ffs fs.Filesystem, grantedAt ...time.Time) []protocol.BlockInfo {
	return f.copyShiftedBlocksWithRelease(ctx, state, blocks, ffs, nil, nil, grantedAt...)
}

func (f *sendReceiveFolder) copyShiftedBlocksWithRelease(ctx context.Context, state copyBlocksState, blocks []protocol.BlockInfo, ffs fs.Filesystem, release func(), report func(string), grantedAt ...time.Time) (result []protocol.BlockInfo) {
	if len(blocks) == 0 || !f.WeakHashEnabled(state.file.Size) || !state.hasCurFile || state.failed() != nil {
		return blocks
	}

	start := time.Now()
	reason, phase := "completed", "admission"
	var stopErr error
	var stats weakhash.Stats
	var finder *weakhash.Finder
	var targets []rollingDiagnosticTarget
	var oldSize int64
	var scanElapsed time.Duration
	var candidateStart time.Time
	var scanComplete bool
	matched, shifted, same, mismatches, verified, processed, noOffsets := 0, 0, 0, 0, 0, 0, 0
	exhausted, ineligible := 0, 0
	predicted, predictedHits, predictedRankSavings := 0, 0, 0
	defer func() {
		// The source-close defer runs first. Do not retain the unique
		// Finder grant while log sinks or formatting are slow.
		if release != nil {
			release()
		}
		if report != nil {
			report(reason)
		}
		if finder != nil {
			stats = finder.Stats()
		}
		var candidateElapsed time.Duration
		if !candidateStart.IsZero() {
			candidateElapsed = time.Since(candidateStart)
		}
		partial := 0
		if processed < len(targets) && targets[processed].outcome == "partial" {
			partial = 1
		}
		f.sl.InfoContext(ctx, "Rolling Adler-32 diagnostic", "file", state.file.Name, "attempt", state.attemptID,
			"reason", reason, "phase", phase, "error", stopErr, "pending", len(blocks),
			"blockSize", state.file.BlockSize(), "oldSize", oldSize, "newSize", state.file.Size,
			"processed", processed, "unmatched", len(result), "partial", partial, "untouched", len(blocks)-processed-partial,
			"matched", matched, "shifted", shifted, "same", same, "mismatches", mismatches, "verified", verified, "noOffsets", noOffsets, "exhausted", exhausted, "ineligible", ineligible,
			"predicted", predicted, "predictedHits", predictedHits, "predictedRankSavings", predictedRankSavings,
			"scanComplete", scanComplete, "scanBytes", stats.ScanBytes, "readBytes", stats.ReadBytes, "actualReadBytes", stats.ActualReadBytes,
			"readCalls", stats.ReadCalls, "scanReadCalls", stats.ScanReadCalls, "candidateReadCalls", stats.CandidateReads,
			"shaVerifiedBytes", int64(verified)*int64(state.file.BlockSize()), "shaBudgetBytes", stats.SHABytes, "windows", stats.Windows, "retainedHits", stats.Hits, "weakHits", stats.Hits+stats.DiscardedHits, "capDropped", stats.DiscardedHits,
			"scanLimit", int64(rollingScanBytes), "readLimit", int64(rollingReadBytes), "shaLimit", int64(rollingSHABytes),
			"scanMs", scanElapsed.Milliseconds(), "candidateMs", candidateElapsed.Milliseconds(), "elapsedMs", time.Since(start).Milliseconds())
		metricRollingSearchStops.WithLabelValues(reason).Inc()
		metricRollingSearchBytes.WithLabelValues("scan").Add(float64(stats.ScanBytes))
		metricRollingSearchBytes.WithLabelValues("read").Add(float64(stats.ActualReadBytes))
		metricRollingSearchBytes.WithLabelValues("verified").Add(float64(int64(verified) * int64(state.file.BlockSize())))
		if !f.sl.Enabled(ctx, slog.LevelDebug) {
			return
		}
		// Emit bounded chunks only after search ends. Each entry is
		// target byte offset : weak (hex) : retained candidates : attempted reads : outcome : source offset.
		for i := 0; i < len(targets); i += 64 {
			end := min(i+64, len(targets))
			entries := make([]string, 0, end-i)
			for _, target := range targets[i:end] {
				entries = append(entries, fmt.Sprintf("%d:%08x:%d:%d:%s:%d", target.offset, target.weak, target.candidates, target.tried, target.outcome, target.source))
			}
			f.sl.DebugContext(ctx, "Rolling Adler-32 diagnostic order", "file", state.file.Name, "attempt", state.attemptID, "first", i, "targets", entries)
		}
	}()
	if len(blocks) > rollingMaxHashes {
		reason = "too_many_targets"
		return blocks
	}
	searchCtx, cancel := state.rollingSearchContext(ctx, grantedAt...)
	defer cancel()
	if err := searchCtx.Err(); err != nil {
		stopErr = err
		reason = rollingDiagnosticReason(err, "cancelled")
		return blocks
	}

	targets = make([]rollingDiagnosticTarget, len(blocks))
	for i, block := range blocks {
		targets[i] = rollingDiagnosticTarget{offset: block.Offset, weak: block.WeakHash, outcome: "untouched"}
	}
	hashes := make([]uint32, 0, len(blocks))
	for _, block := range blocks {
		if block.Size == state.file.BlockSize() && block.WeakHash != 0 {
			hashes = append(hashes, block.WeakHash)
		}
	}
	if len(hashes) == 0 {
		reason = "no_hashes"
		return blocks
	}

	// Do not follow a newly substituted symlink. Check the open handle and
	// path before and after the scan and each candidate read. SHA verification
	// of the actual write buffer remains mandatory even with these checks.
	name := state.curFile.Name
	phase = "source_open"
	before, err := ffs.Lstat(name)
	if err != nil {
		reason, stopErr = "lstat_error", err
		if state.verifyGeneration && fs.IsNotExist(err) {
			state.fail(fmt.Errorf("%w: indexed source disappeared", errRollingBasisModified))
		}
		return blocks
	}
	oldSize = before.Size()
	if state.verifyGeneration && (!before.IsRegular() || oldSize != state.curFile.Size) {
		reason = "indexed_source_changed"
		stopErr = fmt.Errorf("%w: indexed size %d, actual size %d", errRollingBasisModified, state.curFile.Size, oldSize)
		state.fail(stopErr)
		return blocks
	}
	if !before.IsRegular() || oldSize < int64(state.file.BlockSize()) {
		reason = "invalid_source"
		return blocks
	}
	fd, err := ffs.Open(name)
	if err != nil {
		reason, stopErr = "open_error", err
		if state.verifyGeneration && fs.IsNotExist(err) {
			state.fail(fmt.Errorf("%w: indexed source disappeared", errRollingBasisModified))
		}
		return blocks
	}
	defer func() {
		if err := fd.Close(); err != nil {
			// This defer runs before releasing the Finder grant. A source
			// close failure is fatal to installation, even when every
			// candidate was already accepted. Preserve a prior read error.
			stopErr = errors.Join(stopErr, fmt.Errorf("closing rolling source: %w", err))
			reason = "source_close_error"
			state.fail(stopErr)
		}
	}()
	stable := func() bool {
		current, err := fd.Stat()
		switch {
		case err != nil:
			reason, stopErr = "stat_error", err
		case !current.IsRegular():
			reason = "handle_type"
		case current.Size() != before.Size():
			reason = "handle_size"
		case !current.ModTime().Equal(before.ModTime()):
			reason = "handle_mtime"
		default:
			path, err := ffs.Lstat(name)
			switch {
			case err != nil:
				reason, stopErr = "lstat_error", err
			case !path.IsRegular():
				reason = "path_type"
			case path.Size() != before.Size():
				reason = "path_size"
			case !path.ModTime().Equal(before.ModTime()):
				reason = "path_mtime"
			case !ffs.SameFile(before, current):
				reason = "handle_identity"
			case !ffs.SameFile(before, path):
				reason = "path_identity"
			default:
				return true
			}
		}
		if state.verifyGeneration && (stopErr == nil || fs.IsNotExist(stopErr)) {
			stopErr = fmt.Errorf("%w: %s", errRollingBasisModified, reason)
			state.fail(stopErr)
		}
		return false
	}
	phase = "before_scan"
	if !stable() {
		return blocks
	}

	phase = "scan"
	scanStart := time.Now()
	finder, err = weakhash.NewFinderWithStats(searchCtx, fd, before.Size(), state.file.BlockSize(), hashes, weakhash.Limits{
		ScanBytes: rollingScanBytes, ReadBytes: rollingReadBytes, SHABytes: rollingSHABytes, Hashes: rollingMaxHashes,
	}, &stats)
	scanElapsed = time.Since(scanStart)
	if err != nil {
		reason, stopErr = rollingDiagnosticReason(err, "scan_error"), err
		f.sl.DebugContext(ctx, "Rolling Adler-32 scan abandoned", "file", name, "error", err)
		return blocks
	}
	scanComplete = stats.ScanBytes == before.Size()
	phase = "after_scan"
	if !stable() {
		return blocks
	}

	// Revalidate after the scan, before any candidate read or write.
	// Use the file context, not the optional search deadline.
	if err := f.revalidateRolling(ctx, state.sharedPullerState); err != nil {
		reason, stopErr = "generation_check", err
		state.fail(err)
		return blocks
	}

	phase = "candidates"
	candidateStart = time.Now()
	// One bounded candidate buffer. Prefer the previously verified shift,
	// then fall back to the historical order. Write the verified bytes.
	buf := make([]byte, state.file.BlockSize())
	remaining := blocks[:0]
	var prev rollingPrevious
	for i, block := range blocks {
		if err := searchCtx.Err(); err != nil {
			reason, stopErr = rollingDiagnosticReason(err, "cancelled"), err
			return append(remaining, blocks[i:]...)
		}
		if err := state.failed(); err != nil {
			reason, stopErr = "file_failed", err
			return append(remaining, blocks[i:]...)
		}
		target := &targets[i]
		target.outcome = "partial"
		found := false
		offsets := finder.Offsets(block.WeakHash)
		preferred := preferredRollingCandidate(prev, block, offsets, stats.ScanBytes, len(buf))
		prev = rollingPrevious{}
		if block.Size == len(buf) && block.WeakHash != 0 {
			target.candidates = len(offsets)
			if preferred >= 0 {
				predicted++
			}
			for rank := range offsets {
				offset := offsets[candidateIndex(rank, preferred)]
				phase = "candidate_read"
				readsBefore := finder.Stats().CandidateReads
				err := finder.ReadCandidate(searchCtx, offset, buf)
				if finder.Stats().CandidateReads > readsBefore {
					target.tried++
				}
				if err != nil {
					reason, stopErr = rollingDiagnosticReason(err, "candidate_read_error"), err
					if errors.Is(err, weakhash.ErrBudget) {
						if budgetReason := finder.Stats().BudgetReason; budgetReason != "" {
							reason = budgetReason
						}
					}
					return append(remaining, blocks[i:]...)
				}
				phase = "candidate_stability"
				if !stable() {
					return append(remaining, blocks[i:]...)
				}
				if err := searchCtx.Err(); err != nil {
					reason, stopErr = rollingDiagnosticReason(err, "cancelled"), err
					return append(remaining, blocks[i:]...)
				}
				phase = "candidate_sha"
				verified++
				if err := f.verifyBuffer(buf, block); err != nil {
					mismatches++
					continue
				}
				if err := searchCtx.Err(); err != nil {
					reason, stopErr = rollingDiagnosticReason(err, "cancelled"), err
					return append(remaining, blocks[i:]...)
				}
				if err := state.failed(); err != nil {
					reason, stopErr = "file_failed", err
					return append(remaining, blocks[i:]...)
				}
				phase = "destination_open"
				dst, err := state.tempFile()
				if err != nil {
					reason, stopErr = "destination_open_error", err
					return append(remaining, blocks[i:]...)
				}
				// The optional search owns no new writes after its deadline.
				// A started write must finish, even when that deadline expires.
				phase = "destination_write"
				started, err := f.writeRollingBlock(searchCtx, dst, buf, block.Offset)
				if err != nil {
					if !started {
						reason, stopErr = rollingDiagnosticReason(err, "destination_wait_error"), err
					} else {
						reason, stopErr = "destination_write_error", err
						state.fail(fmt.Errorf("shifted block write: %w", err))
					}
					return append(remaining, blocks[i:]...)
				}
				target.source = offset
				if offset != block.Offset {
					if !state.acceptCopy(block, pullerFinderShifted) {
						reason, stopErr = "file_failed", state.failed()
						return append(remaining, blocks[i:]...)
					}
					shifted++
					target.outcome = "shifted"
				} else {
					if !state.acceptCopy(block, pullerFinderSame) {
						reason, stopErr = "file_failed", state.failed()
						return append(remaining, blocks[i:]...)
					}
					same++
					target.outcome = "same"
				}
				prev = rollingPrevious{valid: true, src: offset, dst: block.Offset, size: block.Size}
				if rank == 0 && preferred >= 0 {
					predictedHits++
					predictedRankSavings += preferred
				}
				matched++
				found = true
				break
			}
		}
		if !found {
			switch {
			case block.Size != len(buf) || block.WeakHash == 0:
				target.outcome = "ineligible"
				ineligible++
			case target.candidates == 0:
				target.outcome = "no_offsets"
				noOffsets++
			default:
				target.outcome = "no_match"
				exhausted++
			}
			remaining = append(remaining, block)
		}
		processed++
		phase = "candidates"
	}
	phase = "done"
	if !scanComplete {
		reason = "scan_prefix"
	}
	return remaining
}

// writeRollingBlock includes the limiter wait in the search deadline and
// rechecks it at the writer boundary, after the limiter was obtained.
func (f *sendReceiveFolder) writeRollingBlock(ctx context.Context, dst *lockedWriterAt, buf []byte, offset int64) (bool, error) {
	if err := f.writeLimiter.TakeWithContext(ctx, 1); err != nil {
		return false, err
	}
	defer f.writeLimiter.Give(1)
	return dst.writeBeforeDeadline(ctx, buf, offset)
}
