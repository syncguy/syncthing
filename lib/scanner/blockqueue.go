// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package scanner

import (
	"context"
	"errors"
	"sync"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
)

// HashFile hashes the files and returns a list of blocks representing the file.
func HashFile(ctx context.Context, folderID string, fs fs.Filesystem, path string, blockSize int, counter Counter) ([]protocol.BlockInfo, error) {
	return HashFileWithWeakHash(ctx, folderID, fs, path, blockSize, counter, 0)
}

// HashFileWithWeakHash computes Adler-32 in the same pass when the actual file size meets the positive MiB threshold.
func HashFileWithWeakHash(ctx context.Context, folderID string, fs fs.Filesystem, path string, blockSize int, counter Counter, minSizeMiB int64) ([]protocol.BlockInfo, error) {
	return hashFile(ctx, folderID, fs, path, blockSize, counter, minSizeMiB, nil)
}

// HashFileWithMissingWeakHashes hashes a temporary file, collecting Adler-32
// only for positions missing a signature in the desired file. The caller
// has already checked the folder setting and the desired file size.
func HashFileWithMissingWeakHashes(ctx context.Context, folderID string, fs fs.Filesystem, path string, blockSize int, target []protocol.BlockInfo) ([]protocol.BlockInfo, error) {
	return hashFile(ctx, folderID, fs, path, blockSize, nil, 0, func(i int) bool {
		return i < len(target) && target[i].WeakHash == 0
	})
}

func hashFile(ctx context.Context, folderID string, fs fs.Filesystem, path string, blockSize int, counter Counter, minSizeMiB int64, want func(int) bool) ([]protocol.BlockInfo, error) {
	fd, err := fs.Open(path)
	if err != nil {
		l.Debugln("open:", err)
		return nil, err
	}
	defer fd.Close()
	return hashOpenedFile(ctx, folderID, fd, blockSize, counter, minSizeMiB, want)
}

// HashTemporaryFile distinguishes an absent path from a failed read of an
// existing file. Only an open-time not-exist error is treated as absence.
// The caller must preserve the temporary data on any other failure.
func HashTemporaryFile(ctx context.Context, folderID string, ffs fs.Filesystem, path string, blockSize int, target []protocol.BlockInfo) ([]protocol.BlockInfo, fs.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	fd, err := ffs.Open(path)
	if fs.IsNotExist(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	before, err := fd.Stat()
	if err != nil {
		return nil, nil, errors.Join(err, fd.Close())
	}
	before = fs.PhysicalFileInfo(before)
	if !before.IsRegular() {
		return nil, nil, errors.Join(errors.New("temporary file is not regular"), fd.Close())
	}
	var want func(int) bool
	if target != nil {
		want = func(i int) bool {
			return i < len(target) && target[i].WeakHash == 0
		}
	}
	blocks, err := hashOpenedFile(ctx, folderID, fd, blockSize, nil, 0, want)
	if err == nil {
		var total int64
		for _, block := range blocks {
			total += int64(block.Size)
		}
		if total != before.Size() {
			err = errors.New("incomplete temporary file read")
		}
	}
	if err == nil {
		after, statErr := fd.Stat()
		if statErr != nil {
			err = statErr
		} else {
			after = fs.PhysicalFileInfo(after)
			if !ffs.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
				err = errors.New("temporary file changed during hashing")
			}
		}
	}
	err = errors.Join(err, fd.Close(), ctx.Err())
	if err != nil {
		return nil, nil, err
	}
	return blocks, before, nil
}

func hashOpenedFile(ctx context.Context, folderID string, fd fs.File, blockSize int, counter Counter, minSizeMiB int64, want func(int) bool) ([]protocol.BlockInfo, error) {
	// Get the size and modtime of the file before we start hashing it.

	fi, err := fd.Stat()
	if err != nil {
		l.Debugln("stat before:", err)
		return nil, err
	}
	size := fi.Size()
	modTime := fi.ModTime()

	// Hash the file. This may take a while for large files.

	if minSizeMiB > 0 && size/(1<<20) >= minSizeMiB {
		want = func(int) bool { return true }
	}
	blocks, err := blocksWithWeakHashSelection(ctx, fd, blockSize, size, counter, want)
	if err != nil {
		l.Debugln("blocks:", err)
		return nil, err
	}

	metricHashedBytes.WithLabelValues(folderID).Add(float64(size))

	// Recheck the size and modtime again. If they differ, the file changed
	// while we were reading it and our hash results are invalid.

	fi, err = fd.Stat()
	if err != nil {
		l.Debugln("stat after:", err)
		return nil, err
	}
	if size != fi.Size() || !modTime.Equal(fi.ModTime()) {
		return nil, errors.New("file changed during hashing")
	}

	return blocks, nil
}

// The parallel hasher reads FileInfo structures from the inbox, hashes the
// file to populate the Blocks element and sends it to the outbox. A number of
// workers are used in parallel. The outbox will become closed when the inbox
// is closed and all items handled.
type parallelHasher struct {
	folderID           string
	fs                 fs.Filesystem
	outbox             chan<- ScanResult
	inbox              <-chan protocol.FileInfo
	counter            Counter
	done               chan<- struct{}
	wg                 sync.WaitGroup
	weakHashMinSizeMiB int64
	computeWeak        bool
}

func newParallelHasher(ctx context.Context, folderID string, fs fs.Filesystem, workers int, outbox chan<- ScanResult, inbox <-chan protocol.FileInfo, counter Counter, done chan<- struct{}, minSizeMiB int64, computeWeak bool) {
	ph := &parallelHasher{
		folderID:           folderID,
		fs:                 fs,
		outbox:             outbox,
		inbox:              inbox,
		counter:            counter,
		done:               done,
		weakHashMinSizeMiB: minSizeMiB,
		computeWeak:        computeWeak,
	}

	ph.wg.Add(workers)
	for range workers {
		go ph.hashFiles(ctx)
	}

	go ph.closeWhenDone()
}

func (ph *parallelHasher) hashFiles(ctx context.Context) {
	defer ph.wg.Done()

	for {
		select {
		case f, ok := <-ph.inbox:
			if !ok {
				return
			}

			l.Debugln("started hashing:", f)

			if f.IsDirectory() || f.IsDeleted() {
				panic("Bug. Asked to hash a directory or a deleted file.")
			}

			var want func(int) bool
			if ph.computeWeak {
				want = func(int) bool { return true }
			}
			blocks, err := hashFile(ctx, ph.folderID, ph.fs, f.Name, f.BlockSize(), ph.counter, ph.weakHashMinSizeMiB, want)
			if err != nil {
				handleError(ctx, "hashing", f.Name, err, ph.outbox)
				continue
			}

			f.Blocks = blocks
			f.BlocksHash = protocol.BlocksHash(blocks)

			// The size we saw when initially deciding to hash the file
			// might not have been the size it actually had when we hashed
			// it. Update the size from the block list.

			f.Size = 0
			for _, b := range blocks {
				f.Size += int64(b.Size)
			}

			l.Debugln("completed hashing:", f)
			select {
			case ph.outbox <- ScanResult{File: f}:
			case <-ctx.Done():
				return
			}

		case <-ctx.Done():
			return
		}
	}
}

func (ph *parallelHasher) closeWhenDone() {
	ph.wg.Wait()
	// In case the hasher aborted on context, wait for filesystem
	// walking/progress routine to finish.
	for range ph.inbox {
	}
	if ph.done != nil {
		close(ph.done)
	}
	close(ph.outbox)
}
