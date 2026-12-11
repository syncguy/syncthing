// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"fmt"
	"io"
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

var rollingSearchSlot = make(chan struct{}, 1)

// rollingSearchContext binds the optional search to both folder cancellation
// and the first error of this file. The copier owns the sole search slot;
// no other search can register a cancel function until it releases the slot.
func (s *sharedPullerState) rollingSearchContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, rollingDuration)
	s.mut.Lock()
	if s.err != nil {
		cancel()
	} else {
		s.rollingCancel = cancel
	}
	s.mut.Unlock()
	return ctx, func() {
		s.mut.Lock()
		s.rollingCancel = nil
		s.mut.Unlock()
		cancel()
	}
}

// copyShiftedBlocks runs after native copy attempts. Every pending block
// still belongs to the copier. Return unmatched blocks for the normal pull
// queue; never enqueue a block that has already been written and completed.
func (f *sendReceiveFolder) copyShiftedBlocks(ctx context.Context, state copyBlocksState, blocks []protocol.BlockInfo, ffs fs.Filesystem) []protocol.BlockInfo {
	if len(blocks) == 0 || !f.WeakHashEnabled(state.file.Size) || !state.hasCurFile || state.failed() != nil {
		return blocks
	}
	if len(blocks) > rollingMaxHashes {
		return blocks
	}
	select {
	case rollingSearchSlot <- struct{}{}:
		defer func() { <-rollingSearchSlot }()
	default:
		// Do not delay another folder waiting for the optional optimization.
		return blocks
	}

	searchCtx, cancel := state.rollingSearchContext(ctx)
	defer cancel()
	if searchCtx.Err() != nil {
		return blocks
	}

	hashes := make([]uint32, 0, len(blocks))
	for _, block := range blocks {
		if block.Size == state.file.BlockSize() && block.WeakHash != 0 {
			hashes = append(hashes, block.WeakHash)
		}
	}
	if len(hashes) == 0 {
		return blocks
	}

	// Do not follow a newly substituted symlink. Check the open handle and
	// path before and after the scan and each candidate read. SHA verification
	// of the actual write buffer remains mandatory even with these checks.
	name := state.curFile.Name
	before, err := ffs.Lstat(name)
	if err != nil || !before.IsRegular() || before.Size() < int64(state.file.BlockSize()) {
		return blocks
	}
	fd, err := ffs.Open(name)
	if err != nil {
		return blocks
	}
	defer fd.Close()
	stable := func() bool {
		current, err := fd.Stat()
		if err != nil || !current.IsRegular() || current.Size() != before.Size() || !current.ModTime().Equal(before.ModTime()) {
			return false
		}
		path, err := ffs.Lstat(name)
		return err == nil && path.IsRegular() && path.Size() == before.Size() &&
			path.ModTime().Equal(before.ModTime()) && ffs.SameFile(before, current) && ffs.SameFile(before, path)
	}
	if !stable() {
		return blocks
	}

	finder, err := weakhash.NewFinder(searchCtx, fd, before.Size(), state.file.BlockSize(), hashes, weakhash.Limits{
		ScanBytes: rollingScanBytes, ReadBytes: rollingReadBytes, SHABytes: rollingSHABytes, Hashes: rollingMaxHashes,
	})
	if err != nil {
		f.sl.DebugContext(ctx, "Rolling Adler-32 scan abandoned", "file", name, "error", err)
		return blocks
	}
	matched, mismatches := 0, 0
	defer func() {
		stats := finder.Stats()
		f.sl.DebugContext(ctx, "Rolling Adler-32 search", "file", name, "matched", matched, "mismatches", mismatches,
			"scanBytes", stats.ScanBytes, "readBytes", stats.ReadBytes, "shaBudgetBytes", stats.SHABytes,
			"windows", stats.Windows, "hits", stats.Hits)
	}()
	if !stable() {
		return blocks
	}

	// One bounded candidate buffer; reread candidates in historical offset
	// order. No CopyRange: the exact SHA-verified bytes are written.
	buf := make([]byte, state.file.BlockSize())
	remaining := blocks[:0]
	for i, block := range blocks {
		if searchCtx.Err() != nil || state.failed() != nil {
			return append(remaining, blocks[i:]...)
		}
		found := false
		if block.Size == len(buf) && block.WeakHash != 0 {
			for _, offset := range finder.Offsets(block.WeakHash) {
				if err := finder.ReadCandidate(searchCtx, offset, buf); err != nil {
					return append(remaining, blocks[i:]...)
				}
				if !stable() || searchCtx.Err() != nil {
					return append(remaining, blocks[i:]...)
				}
				if err := f.verifyBuffer(buf, block); err != nil {
					mismatches++
					continue
				}
				if searchCtx.Err() != nil || state.failed() != nil {
					return append(remaining, blocks[i:]...)
				}
				dst, err := state.tempFile()
				if err != nil {
					return append(remaining, blocks[i:]...)
				}
				// Once verification has completed, use the ordinary folder
				// cancellation and write-error path, not a search timeout.
				err = f.withLimiter(ctx, func() error {
					n, err := dst.WriteAt(buf, block.Offset)
					if err == nil && n != len(buf) {
						err = io.ErrShortWrite
					}
					return err
				})
				if err != nil {
					state.fail(fmt.Errorf("shifted block write: %w", err))
					return append(remaining, blocks[i:]...)
				}
				if offset != block.Offset {
					state.copiedFromOriginShifted(block.Size)
				} else {
					state.copiedFromOrigin(block.Size)
				}
				state.copyDone(block)
				matched++
				found = true
				break
			}
		}
		if !found {
			remaining = append(remaining, block)
		}
	}
	return remaining
}
