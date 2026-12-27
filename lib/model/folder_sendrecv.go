// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/internal/fsutil"
	"github.com/syncthing/syncthing/internal/itererr"
	"github.com/syncthing/syncthing/internal/slogutil"
	"github.com/syncthing/syncthing/lib/build"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/ignore"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/scanner"
	"github.com/syncthing/syncthing/lib/semaphore"
	"github.com/syncthing/syncthing/lib/versioner"
)

var (
	blockStats    = make(map[string]int)
	blockStatsMut sync.Mutex
)

func init() {
	folderFactories[config.FolderTypeSendReceive] = newSendReceiveFolder
}

// The channel carries only the reservation, with one canonical descriptor.
type pullBlockState = *networkTicket

// A copyBlocksState is passed to copy routine if the file has blocks to be
// copied.
type copyBlocksState struct {
	*sharedPullerState

	blocks []protocol.BlockInfo
	have   int
}

// Which filemode bits to preserve
const retainBits = fs.ModeSetgid | fs.ModeSetuid | fs.ModeSticky

var (
	activity                  = newDeviceActivity()
	errNoDevice               = errors.New("peers who had this file went away, or the file has changed while syncing. will retry later")
	errDirPrefix              = "directory has been deleted on a remote device but "
	errDirHasToBeScanned      = errors.New(errDirPrefix + "contains changed files, scheduling scan")
	errDirHasIgnored          = errors.New(errDirPrefix + "contains ignored files (see ignore documentation for (?d) prefix)")
	errDirNotEmpty            = errors.New(errDirPrefix + "is not empty; the contents are probably ignored on that remote device, but not locally")
	errNotAvailable           = errors.New("no connected device has the required version of this file")
	errModified               = errors.New("file modified but not rescanned; will try again later")
	errUnexpectedDirOnFileDel = errors.New("encountered directory when trying to remove file/symlink")
	errIncompatibleSymlink    = errors.New("incompatible symlink entry; rescan with newer Syncthing on source")
	contextRemovingOldItem    = "removing item to be replaced"
)

type dbUpdateType int

func (d dbUpdateType) String() string {
	switch d {
	case dbUpdateHandleDir:
		return "dbUpdateHandleDir"
	case dbUpdateDeleteDir:
		return "dbUpdateDeleteDir"
	case dbUpdateHandleFile:
		return "dbUpdateHandleFile"
	case dbUpdateDeleteFile:
		return "dbUpdateDeleteFile"
	case dbUpdateShortcutFile:
		return "dbUpdateShortcutFile"
	case dbUpdateHandleSymlink:
		return "dbUpdateHandleSymlink"
	case dbUpdateInvalidate:
		return "dbUpdateHandleInvalidate"
	}
	panic(fmt.Sprintf("unknown dbUpdateType %d", d))
}

const (
	dbUpdateHandleDir dbUpdateType = iota
	dbUpdateDeleteDir
	dbUpdateHandleFile
	dbUpdateDeleteFile
	dbUpdateShortcutFile
	dbUpdateHandleSymlink
	dbUpdateInvalidate
)

const (
	defaultCopiers          = 2
	defaultPullerPause      = 60 * time.Second
	defaultPullerPendingKiB = 2 * protocol.MaxBlockSize / 1024

	maxPullerIterations = 3
)

type dbUpdateJob struct {
	file        protocol.FileInfo
	jobType     dbUpdateType
	receipt     *fileIndexReceipt
	receiptOnly bool // terminal rename part which must not mutate the index
}

// fileIndexReceipt contains only scalar accounting data, never the pull state
// or its buffers. An installed file is not a confirmed index update.
type fileIndexReceipt struct {
	attemptID         uint64
	installed         time.Time
	journalKey        string
	verifyGeneration  bool
	dependencyContext context.Context // live finisher context, not persisted
	metadata          bool
	cleanupArchive    bool
	resolved          bool // database worker only
	rollingLease      *rollingFileLease

	reused, copied, pulled, origin, shifted, minBlocks int
	sources                                            PullerSourcesV1
	rename                                             *renameIndexReceipt
}

// Both rename jobs share this receipt. Only the database worker mutates
// its outcome fields, including when the jobs span two batches.
type renameIndexReceipt struct {
	attemptID      uint64
	source, target string
	blocks         int
	bytes          int64
	outcomes       map[string]string
	journalKey     string
	finishArchive  func(bool) error
}

var nextFileIndexAttempt atomic.Uint64
var fileIndexAttemptEpoch = rand.Text()

type sendReceiveFolder struct {
	*folder

	queue              *jobQueue
	blockPullReorderer blockPullReorderer
	writeLimiter       *semaphore.Semaphore

	tempPullErrors map[string]string // pull errors that might be just transient
}

func newSendReceiveFolder(model *model, ignores *ignore.Matcher, cfg config.FolderConfiguration, ver versioner.Versioner, evLogger events.Logger, ioLimiter *semaphore.Semaphore) service {
	f := &sendReceiveFolder{
		folder:             newFolder(model, ignores, cfg, evLogger, ioLimiter, ver),
		queue:              newJobQueue(),
		blockPullReorderer: newBlockPullReorderer(cfg.BlockPullOrder, model.id, cfg.DeviceIDs()),
		writeLimiter:       semaphore.New(cfg.MaxConcurrentWrites),
	}
	f.puller = f

	if f.Copiers == 0 {
		// "Copiers" is effectively the concurrency level for a number of
		// different processes in the folder runner, not only the specific
		// copy step. TODO: Rename this config option at some point.
		f.Copiers = defaultCopiers
	}
	// Cap the copiers at 2*NumCPU, so that we have a known upper bound.
	f.Copiers = min(f.Copiers, 2*runtime.NumCPU())

	// If the configured max amount of pending data is zero, we use the
	// default. If it's configured to something non-zero but less than the
	// protocol block size we adjust it upwards accordingly.
	if f.PullerMaxPendingKiB == 0 {
		f.PullerMaxPendingKiB = defaultPullerPendingKiB
	}
	if blockSizeKiB := protocol.MaxBlockSize / 1024; f.PullerMaxPendingKiB < blockSizeKiB {
		f.PullerMaxPendingKiB = blockSizeKiB
	}

	return f
}

// pull returns true if it manages to get all needed items from peers, i.e. get
// the device in sync with the global state.
func (f *sendReceiveFolder) pull(ctx context.Context) (bool, error) {
	f.sl.DebugContext(ctx, "Pulling")

	scanChan := make(chan string)
	go f.pullScannerRoutine(ctx, scanChan)
	defer func() {
		close(scanChan)
	}()

	metricFolderPulls.WithLabelValues(f.ID).Inc()
	pullCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go addTimeUntilCancelled(pullCtx, metricFolderPullSeconds.WithLabelValues(f.ID))

	changed := 0

	f.errorsMut.Lock()
	f.pullErrors = nil
	f.errorsMut.Unlock()

	var err error
	for tries := range maxPullerIterations {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}

		// Needs to be set on every loop, as the puller might have set
		// it to FolderSyncing during the last iteration.
		f.setState(FolderSyncPreparing)

		changed, err = f.pullerIteration(ctx, scanChan)
		if err != nil {
			return false, err
		}

		f.sl.DebugContext(ctx, "Pull iteration completed", "changed", changed, "try", tries+1)

		if changed == 0 {
			// No files were changed by the puller, so we are in sync, or we
			// are unable to make further progress for the moment.
			break
		}
	}

	f.errorsMut.Lock()
	pullErrNum := len(f.tempPullErrors)
	if pullErrNum > 0 {
		f.pullErrors = make([]FileError, 0, len(f.tempPullErrors))
		for path, err := range f.tempPullErrors {
			f.sl.WarnContext(ctx, "Failed to sync", slogutil.FilePath(path), slogutil.Error(err))
			f.pullErrors = append(f.pullErrors, FileError{
				Err:  err,
				Path: path,
			})
		}
		f.tempPullErrors = nil
	}
	f.errorsMut.Unlock()

	if pullErrNum > 0 {
		f.evLogger.Log(events.FolderErrors, map[string]any{
			"folder": f.folderID,
			"errors": f.Errors(),
		})
	}

	// We're done if we didn't change anything and didn't fail to change
	// anything
	return changed == 0 && pullErrNum == 0, nil
}

// pullerIteration runs a single puller iteration for the given folder and
// returns the number of items whose database updates were confirmed.
// One puller iteration handles all files currently
// flagged as needed in the folder.
func (f *sendReceiveFolder) pullerIteration(ctx context.Context, scanChan chan<- string) (int, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	f.errorsMut.Lock()
	f.tempPullErrors = make(map[string]string)
	f.errorsMut.Unlock()

	pullChan := make(chan pullBlockState, f.Copiers)
	copyChan := make(chan copyBlocksState, f.Copiers)
	finisherChan := make(chan *sharedPullerState, f.Copiers)
	dbUpdateChan := make(chan dbUpdateJob, f.Copiers)

	var pullWg sync.WaitGroup
	var copyWg sync.WaitGroup
	var doneWg sync.WaitGroup
	var updateWg sync.WaitGroup
	rollingIter := &rollingIteration{coord: processFinder}

	f.sl.DebugContext(ctx, "Starting puller iteration", "copiers", f.Copiers, "pullerPendingKiB", f.PullerMaxPendingKiB)

	var changed int // only read after updateWg closes
	var dbErr error // only read after updateWg closes
	updateWg.Go(func() {
		// dbUpdaterRoutine finishes when dbUpdateChan is closed
		changed, dbErr = f.dbUpdaterRoutine(dbUpdateChan, scanChan, cancel)
	})

	for range f.Copiers {
		copyWg.Go(func() {
			// copierRoutine finishes when copyChan is closed
			f.copierRoutine(ctx, copyChan, pullChan, finisherChan, rollingIter)
		})
	}

	pullWg.Go(func() {
		// pullerRoutine finishes when pullChan is closed
		f.pullerRoutine(ctx, pullChan, finisherChan)
	})

	// finisherRoutine finishes when finisherChan is closed
	for range f.Copiers {
		doneWg.Go(func() {
			f.finisherRoutine(ctx, finisherChan, dbUpdateChan, scanChan)
		})
	}

	fileDeletions, dirDeletions, err := f.processNeeded(ctx, dbUpdateChan, copyChan, scanChan, rollingPreparation{iter: rollingIter, pulls: pullChan, out: finisherChan, cancel: cancel})
	if err != nil {
		cancel()
	}

	// Signal copy and puller routines that we are done with the in data for
	// this iteration. Wait for them to finish.
	close(copyChan)
	copyWg.Wait()
	// Detached Finder continuations can still send network and finisher work.
	rollingIter.sealAndWait()
	close(pullChan)
	pullWg.Wait()

	// Signal the finisher chan that there will be no more input and wait
	// for it to finish.
	close(finisherChan)
	doneWg.Wait()

	if err == nil && ctx.Err() == nil {
		f.processDeletions(ctx, fileDeletions, dirDeletions, dbUpdateChan, scanChan)
	}

	// Wait for db updates and scan scheduling to complete
	close(dbUpdateChan)
	updateWg.Wait()

	f.queue.Reset()

	if dbErr != nil {
		return changed, dbErr
	}
	if err == nil {
		err = f.reconcileRenameGuards()
	}
	if err == nil {
		err = f.reconcileReplacementCleanup()
	}
	// A failed installation may have produced no DB job. Do not start a
	// second iteration over a path whose durable intent is unresolved.
	if err == nil {
		if pending, checkErr := f.hasInstallIntents(); checkErr != nil {
			err = checkErr
		} else if pending {
			err = errors.New("installation reconciliation pending")
		}
	}
	return changed, err
}

// A single admitted RH image is prepared independently of ordinary copiers.
// The direct hand-off carries one state; admission remains in jobQueue.
type rollingPreparation struct {
	iter   *rollingIteration
	pulls  chan<- pullBlockState
	out    chan<- *sharedPullerState
	cancel context.CancelFunc
}

func (f *sendReceiveFolder) processNeeded(ctx context.Context, dbUpdateChan chan<- dbUpdateJob, copyChan chan<- copyBlocksState, scanChan chan<- string, preparation ...rollingPreparation) (_ map[string]protocol.FileInfo, _ []protocol.FileInfo, retErr error) {
	var dirDeletions []protocol.FileInfo
	fileDeletions := map[string]protocol.FileInfo{}
	buckets := map[string][]protocol.FileInfo{}
	dependentTargets := make(map[string]struct{})

	// Iterate the list of items that we need and sort them into piles.
	// Regular files to pull goes into the file queue, everything else
	// (directories, symlinks and deletes) goes into the "process directly"
	// pile.
loop:
	for file, err := range itererr.Zip(f.model.sdb.AllNeededGlobalFiles(f.folderID, protocol.LocalDeviceID, f.Order, 0, 0)) {
		if err != nil {
			return nil, nil, err
		}
		select {
		case <-ctx.Done():
			break loop
		default:
		}

		if f.IgnoreDelete && file.IsDeleted() {
			f.sl.DebugContext(ctx, "Ignoring file deletion per config", slogutil.FilePath(file.FileName()))
			continue
		}

		switch {
		case f.ignores.Match(file.Name).IsIgnored():
			file.SetIgnored()
			f.sl.DebugContext(ctx, "Handling ignored file", file.LogAttr())
			dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateInvalidate}

		case build.IsWindows && fs.WindowsInvalidFilename(file.Name) != nil:
			if file.IsDeleted() {
				// Just pretend we deleted it, no reason to create an error
				// about a deleted file that we can't have anyway.
				// Reason we need it in the first place is, that it was
				// ignored at some point.
				dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateDeleteFile}
			} else {
				// We can't pull an invalid file. Grab the error again since
				// we couldn't assign it directly in the case clause.
				f.newPullError(file.Name, fs.WindowsInvalidFilename(file.Name))
			}

		case file.IsDeleted():
			switch {
			case file.IsDirectory():
				// Perform directory deletions at the end, as we may have
				// files to delete inside them before we get to that point.
				dirDeletions = append(dirDeletions, file)
			case file.IsSymlink():
				f.deleteFile(file, dbUpdateChan, scanChan, ctx)
			default:
				df, ok, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
				if err != nil {
					return nil, nil, err
				}
				// Local file can be already deleted, but with a lower version
				// number, hence the deletion coming in again as part of
				// WithNeed, furthermore, the file can simply be of the wrong
				// type if we haven't yet managed to pull it.
				if ok && !df.IsDeleted() && !df.IsSymlink() && !df.IsDirectory() && !df.IsInvalid() {
					fileDeletions[file.Name] = file
					// Put files into buckets per first hash
					key := string(df.BlocksHash)
					buckets[key] = append(buckets[key], df)
				} else {
					f.deleteFileWithCurrent(file, df, ok, dbUpdateChan, scanChan, ctx)
				}
			}

		case file.Type == protocol.FileInfoTypeFile:
			curFile, hasCurFile, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
			if err != nil {
				return nil, nil, err
			}
			if hasCurFile && curFile.Type == file.Type && file.BlocksEqual(curFile) {
				// We are supposed to copy the entire file, and then fetch nothing. We
				// are only updating metadata, so we don't actually *need* to make the
				// copy.
				f.shortcutFile(file, curFile, dbUpdateChan, scanChan)
			} else {
				// Queue files for processing after directories and symlinks.
				f.queue.Push(file.Name, file.Size, file.ModTime())
			}

		case (build.IsWindows || build.IsAndroid) && file.IsSymlink():
			if err := f.handleSymlinkCheckExisting(file, scanChan); err != nil {
				f.newPullError(file.Name, fmt.Errorf("handling unsupported symlink: %w", err))
				break
			}
			file.SetUnsupported()
			f.sl.DebugContext(ctx, "Invalidating unsupported symlink", slogutil.FilePath(file.Name))
			dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateInvalidate}

		case file.IsDirectory() && !file.IsSymlink():
			f.sl.DebugContext(ctx, "Handling directory", slogutil.FilePath(file.Name))
			if f.checkParent(file.Name, scanChan) {
				f.handleDir(file, dbUpdateChan, scanChan)
			}

		case file.IsSymlink():
			f.sl.DebugContext(ctx, "Handling symlink", slogutil.FilePath(file.Name))
			if f.checkParent(file.Name, scanChan) {
				f.handleSymlink(file, dbUpdateChan, scanChan)
			}

		default:
			panic("unhandleable item type, can't happen")
		}
	}

	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	default:
	}

	// Process the file queue.

	var lease *rollingFileLease
	defer func() { lease.close() }()
	var prepWg sync.WaitGroup
	defer func() {
		if retErr != nil && len(preparation) > 0 {
			preparation[0].cancel()
		}
		prepWg.Wait()
	}()
nextFile:
	for {
		lease.close()
		lease = nil
		select {
		case <-ctx.Done():
			return fileDeletions, dirDeletions, ctx.Err()
		default:
		}

		var entry jobQueueEntry
		var ok bool
		if f.WeakHashMinSizeMiB > 0 && f.Type != config.FolderTypeReceiveEncrypted {
			entry, lease, ok = f.popRollingFile(ctx)
		} else {
			entry, ok = f.queue.popForPull()
		}
		if !ok {
			if err := ctx.Err(); err != nil {
				return fileDeletions, dirDeletions, err
			}
			break
		}
		fileName := entry.name

		fi, ok, err := f.model.sdb.GetGlobalFile(f.folderID, fileName)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			// File is no longer in the index. Mark it as done and drop it.
			f.queue.Done(fileName)
			continue
		}

		if fi.IsDeleted() || fi.IsInvalid() || fi.Type != protocol.FileInfoTypeFile {
			// The item has changed type or status in the index while we
			// were processing directories above.
			f.queue.Done(fileName)
			continue
		}

		if fi.Size != entry.size && (lease != nil || f.WeakHashEnabled(fi.Size)) {
			entry.size = fi.Size
			f.queue.requeueForPull(entry)
			continue
		}

		// A matching deleted source is a potential block supplier, not
		// permission to move unverified bytes or commit two paths without
		// a journal. Keep it through this iteration; if the target fails,
		// the next iteration will protect it again. Once the ordinary
		// installation is committed, the target is no longer needed and
		// the remaining deletion can proceed independently.
		if len(fi.BlocksHash) > 0 {
			for _, candidate := range buckets[string(fi.BlocksHash)] {
				if f.isInstallDescendant(candidate.Name, fi.Name) {
					dependentTargets[fi.Name] = struct{}{}
				}
				if _, ok := fileDeletions[candidate.Name]; !ok {
					continue
				}
				desired := fileDeletions[candidate.Name]
				// Keep the existing case-only handling temporarily, only
				// when both spellings refer to the same physical name.
				// This branch requires its own journal qualification.
				if strings.EqualFold(candidate.Name, fi.Name) {
					var caseErr *fs.CaseConflictError
					if _, err := f.mtimefs.Lstat(fi.Name); errors.As(err, &caseErr) && caseErr.Real == candidate.Name {
						delete(fileDeletions, candidate.Name)
						if err := f.renameFile(ctx, candidate, desired, fi, dbUpdateChan, scanChan); err != nil {
							f.newPullError(fileName, err)
						}
						f.queue.Done(fileName)
						continue nextFile
					}
				}
				// Persist protection before the ordinary target can be
				// installed. A later iteration or process must not forget
				// the local source just because this target left Need.
				if err := f.protectRenameSource(candidate, fi); err != nil {
					return nil, nil, err
				}
				delete(fileDeletions, candidate.Name)
			}
		}

		if !f.checkParent(fi.Name, scanChan) {
			f.queue.Done(fileName)
			continue
		}

		// Verify there is some availability for the file before we start
		// processing it
		devices := f.model.fileAvailability(f.FolderConfiguration, fi)
		if len(devices) == 0 {
			f.newPullError(fileName, errNotAvailable)
			f.queue.Done(fileName)
			continue
		}

		// RH inspection, including hashing a partial .tmp, must not
		// occupy the ordinary queue parser or sole ordinary copier.
		if lease != nil && len(preparation) > 0 {
			prep := preparation[0]
			admitted := lease
			lease = nil
			prepWg.Go(func() {
				single := make(chan copyBlocksState, 1)
				if err := f.handleFileWithPipeline(ctx, fi, single, true, admitted, entry.bumped); err != nil {
					f.newPullError(fileName, err)
					f.queue.Done(fileName)
					admitted.close()
					return
				}
				close(single)
				f.copierRoutine(ctx, single, prep.pulls, prep.out, prep.iter)
			})
			continue
		}

		// The ordinary path keeps its existing disk-space policy.
		if err := f.CheckAvailableSpace(uint64(fi.Size)); err != nil { //nolint:gosec
			f.newPullError(fileName, err)
			f.queue.Done(fileName)
			continue
		}

		if err := f.handleFileWithPipeline(ctx, fi, copyChan, f.WeakHashEnabled(fi.Size), lease, entry.bumped); err != nil {
			f.newPullError(fileName, err)
			f.queue.Done(fileName)
		} else {
			// The published state owns both the preparation and file lease.
			lease = nil
		}
	}

	// Nested directory tombstones belonging to a same-content transition
	// are handled by its durable plan, not by the ordinary deletion pass.
	dirDeletions = slices.DeleteFunc(dirDeletions, func(dir protocol.FileInfo) bool {
		for target := range dependentTargets {
			if f.isInstallDescendant(dir.Name, target) {
				return true
			}
		}
		return false
	})
	return fileDeletions, dirDeletions, nil
}

func (f *sendReceiveFolder) processDeletions(ctx context.Context, fileDeletions map[string]protocol.FileInfo, dirDeletions []protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	for _, file := range fileDeletions {
		select {
		case <-ctx.Done():
			return
		default:
		}

		f.deleteFile(file, dbUpdateChan, scanChan, ctx)
	}

	// Process in reverse order to delete depth first
	for i := range dirDeletions {
		select {
		case <-ctx.Done():
			return
		default:
		}

		dir := dirDeletions[len(dirDeletions)-i-1]
		f.sl.DebugContext(ctx, "Deleting directory", slogutil.FilePath(dir.Name))
		f.deleteDir(dir, dbUpdateChan, scanChan)
	}
}

// handleDir creates or updates the given directory
func (f *sendReceiveFolder) handleDir(file protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	defer f.lockSourceMutation()()
	// Used in the defer closure below, updated by the function body. Take
	// care not declare another err.
	var err error

	f.evLogger.Log(events.ItemStarted, map[string]string{
		"folder": f.folderID,
		"item":   file.Name,
		"type":   "dir",
		"action": "update",
	})

	defer func() {
		slog.Info("Created or updated directory", f.LogAttr(), file.LogAttr())
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"folder": f.folderID,
			"item":   file.Name,
			"error":  events.Error(err),
			"type":   "dir",
			"action": "update",
		})
	}()

	mode := fs.FileMode(file.Permissions & 0o777)
	if f.IgnorePerms || file.NoPermissions {
		mode = 0o777
	}

	f.sl.Debug("Need dir", "file", file, "cur", slogutil.Expensive(func() any {
		curFile, _, _ := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
		return curFile
	}))
	info, err := f.mtimefs.Lstat(file.Name)
	switch {
	// There is already something under that name, we need to handle that.
	// Unless it already is a directory, as we only track permissions,
	// that don't result in a conflict.
	case err == nil && !info.IsDir():
		// Check that it is what we have in the database.
		curFile, hasCurFile, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
		if err != nil {
			f.newPullError(file.Name, fmt.Errorf("handling dir: %w", err))
			return
		}
		if err := f.scanIfItemChanged(file.Name, info, curFile, hasCurFile, false, scanChan); err != nil {
			f.newPullError(file.Name, fmt.Errorf("handling dir: %w", err))
			return
		}

		if err := f.checkRenameSourceDeletion(context.Background(), file, curFile, hasCurFile); err != nil {
			f.newPullError(file.Name, fmt.Errorf("handling dir: %w", err))
			return
		}

		// Remove it to replace with the dir.
		if !curFile.IsSymlink() && file.InConflictWith(curFile) {
			// The new file has been changed in conflict with the existing one. We
			// should file it away as a conflict instead of just removing or
			// archiving.
			// Symlinks aren't checked for conflicts.

			err = f.inWritableDir(func(name string) error {
				return f.moveForConflict(name, file.ModifiedBy.String(), scanChan)
			}, curFile.Name)
		} else {
			err = f.deleteItemOnDisk(curFile, scanChan)
		}
		if err != nil {
			f.newPullError(file.Name, err)
			return
		}
		fallthrough
	// The directory doesn't exist, so we create it with the right
	// mode bits from the start.
	case err != nil && fs.IsNotExist(err):
		// We declare a function that acts on only the path name, so
		// we can pass it to InWritableDir. We use a regular Mkdir and
		// not MkdirAll because the parent should already exist.
		mkdir := func(path string) error {
			err = f.mtimefs.Mkdir(path, mode)
			if err != nil {
				return err
			}

			// Set the platform data (ownership, xattrs, etc).
			if err := f.setPlatformData(&file, path); err != nil {
				return err
			}

			if f.IgnorePerms || file.NoPermissions {
				return nil
			}

			// Stat the directory so we can check its permissions.
			info, err := f.mtimefs.Lstat(path)
			if err != nil {
				return err
			}

			// Mask for the bits we want to preserve and add them in to the
			// directories permissions.
			return f.mtimefs.Chmod(path, mode|(info.Mode()&retainBits))
		}

		if err = f.inWritableDir(mkdir, file.Name); err == nil {
			dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateHandleDir}
		} else {
			f.newPullError(file.Name, fmt.Errorf("creating directory: %w", err))
		}
		return
	// Weird error when stat()'ing the dir. Probably won't work to do
	// anything else with it if we can't even stat() it.
	case err != nil:
		f.newPullError(file.Name, fmt.Errorf("checking file to be replaced: %w", err))
		return
	}

	// The directory already exists, so we just correct the metadata. (We
	// don't handle modification times on directories, because that sucks...)
	// It's OK to change mode bits on stuff within non-writable directories.
	if !f.IgnorePerms && !file.NoPermissions {
		if err := f.mtimefs.Chmod(file.Name, mode|(info.Mode()&retainBits)); err != nil {
			f.newPullError(file.Name, fmt.Errorf("handling dir (setting permissions): %w", err))
			return
		}
	}
	if err := f.setPlatformData(&file, file.Name); err != nil {
		f.newPullError(file.Name, fmt.Errorf("handling dir (setting metadata): %w", err))
		return
	}
	dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateHandleDir}
}

// checkParent verifies that the thing we are handling lives inside a directory,
// and not a symlink or regular file. It also resurrects missing parent dirs.
func (f *sendReceiveFolder) checkParent(file string, scanChan chan<- string) bool {
	parent := filepath.Dir(file)

	if err := osutil.TraversesSymlink(f.mtimefs, parent); err != nil {
		f.newPullError(file, fmt.Errorf("checking parent dirs: %w", err))
		return false
	}

	// issues #114 and #4475: This works around a race condition
	// between two devices, when one device removes a directory and the
	// other creates a file in it. However that happens, we end up with
	// a directory for "foo" with the delete bit, but a file "foo/bar"
	// that we want to sync. We never create the directory, and hence
	// fail to create the file and end up looping forever on it. This
	// breaks that by creating the directory and scheduling a scan,
	// where it will be found and the delete bit on it removed. The
	// user can then clean up as they like...
	// This can also occur if an entire tree structure was deleted, but only
	// a leave has been scanned.
	//
	// And if this is an encrypted folder:
	// Encrypted files have made-up filenames with two synthetic parent
	// directories which don't have any meaning. Create those if necessary.
	if _, err := f.mtimefs.Lstat(parent); !fs.IsNotExist(err) {
		f.sl.Debug("Parent directory exists", slogutil.FilePath(file))
		return true
	}
	f.sl.Debug("Creating parent directory", slogutil.FilePath(file))
	if err := f.mkdirAllWithOwnership(parent); err != nil {
		f.newPullError(file, fmt.Errorf("creating parent dir: %w", err))
		return false
	}
	if f.Type != config.FolderTypeReceiveEncrypted {
		scanChan <- parent
	}
	return true
}

// mkdirAllWithOwnership creates missing parents from the top down so each
// directory inherits the ownership of its parent before creating children.
func (f *sendReceiveFolder) mkdirAllWithOwnership(path string) error {
	if !f.CopyOwnershipFromParent || build.IsWindows {
		return f.mtimefs.MkdirAll(path, fs.ModePerm)
	}

	if _, err := f.mtimefs.Lstat(path); !fs.IsNotExist(err) {
		// Let MkdirAll check that an existing path is a directory.
		return f.mtimefs.MkdirAll(path, fs.ModePerm)
	}
	parent := filepath.Dir(path)
	if parent == path {
		return fs.ErrNotExist
	}
	if err := f.mkdirAllWithOwnership(parent); err != nil {
		return err
	}
	if err := f.mtimefs.Mkdir(path, fs.ModePerm); err != nil {
		if fs.IsExist(err) {
			// Another process may have created it. Preserve its ownership.
			return f.mtimefs.MkdirAll(path, fs.ModePerm)
		}
		return err
	}
	return f.copyOwnershipFromParent(path)
}

// handleSymlink creates or updates the given symlink
func (f *sendReceiveFolder) handleSymlink(file protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	// Used in the defer closure below, updated by the function body. Take
	// care not declare another err.
	var err error

	f.evLogger.Log(events.ItemStarted, map[string]string{
		"folder": f.folderID,
		"item":   file.Name,
		"type":   "symlink",
		"action": "update",
	})

	defer func() {
		if err != nil {
			slog.Warn("Failed to handle symlink", f.LogAttr(), file.LogAttr(), slogutil.Error(err))
		} else {
			slog.Info("Created or updated symlink", f.LogAttr(), file.LogAttr())
		}
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"folder": f.folderID,
			"item":   file.Name,
			"error":  events.Error(err),
			"type":   "symlink",
			"action": "update",
		})
	}()

	f.sl.Debug("Need symlink", slogutil.FilePath(file.Name), slog.Any("cur", slogutil.Expensive(func() any {
		curFile, _, _ := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
		return curFile
	})))

	if len(file.SymlinkTarget) == 0 {
		// Index entry from a Syncthing predating the support for including
		// the link target in the index entry. We log this as an error.
		f.newPullError(file.Name, errIncompatibleSymlink)
		return
	}

	if err = f.handleSymlinkCheckExisting(file, scanChan); err != nil {
		f.newPullError(file.Name, fmt.Errorf("handling symlink: %w", err))
		return
	}

	// We declare a function that acts on only the path name, so
	// we can pass it to InWritableDir.
	createLink := func(path string) error {
		if err := f.mtimefs.CreateSymlink(string(file.SymlinkTarget), path); err != nil {
			return err
		}
		return f.setPlatformData(&file, path)
	}

	if err = f.inWritableDir(createLink, file.Name); err == nil {
		dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateHandleSymlink}
	} else {
		f.newPullError(file.Name, fmt.Errorf("symlink create: %w", err))
	}
}

func (f *sendReceiveFolder) handleSymlinkCheckExisting(file protocol.FileInfo, scanChan chan<- string) error {
	defer f.lockSourceMutation()()
	// If there is already something under that name, we need to handle that.
	info, err := f.mtimefs.Lstat(file.Name)
	if err != nil {
		if fs.IsNotExist(err) {
			return nil
		}
		return err
	}
	// Check that it is what we have in the database.
	curFile, hasCurFile, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
	if err != nil {
		return err
	}
	if err := f.scanIfItemChanged(file.Name, info, curFile, hasCurFile, false, scanChan); err != nil {
		return err
	}
	if err := f.checkRenameSourceDeletion(context.Background(), file, curFile, hasCurFile); err != nil {
		return err
	}
	// Remove it to replace with the symlink. This also handles the
	// "change symlink type" path.
	if !curFile.IsDirectory() && !curFile.IsSymlink() && file.InConflictWith(curFile) {
		// The new file has been changed in conflict with the existing one. We
		// should file it away as a conflict instead of just removing or
		// archiving.
		// Directories and symlinks aren't checked for conflicts.

		return f.inWritableDir(func(name string) error {
			return f.moveForConflict(name, file.ModifiedBy.String(), scanChan)
		}, curFile.Name)
	} else {
		return f.deleteItemOnDisk(curFile, scanChan)
	}
}

// deleteDir attempts to remove a directory that was deleted on a remote
func (f *sendReceiveFolder) deleteDir(file protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	// Used in the defer closure below, updated by the function body. Take
	// care not declare another err.
	var err error

	f.evLogger.Log(events.ItemStarted, map[string]string{
		"folder": f.folderID,
		"item":   file.Name,
		"type":   "dir",
		"action": "delete",
	})

	defer func() {
		if err != nil {
			f.newPullError(file.Name, fmt.Errorf("delete dir: %w", err))
			slog.Info("Failed to delete directory", f.LogAttr(), file.LogAttr(), slogutil.Error(err))
		} else {
			slog.Info("Deleted directory", f.LogAttr(), file.LogAttr())
		}
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"folder": f.folderID,
			"item":   file.Name,
			"error":  events.Error(err),
			"type":   "dir",
			"action": "delete",
		})
	}()

	cur, hasCur, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
	if err != nil {
		return
	}

	if err = f.checkToBeDeleted(file, cur, hasCur, scanChan); err != nil {
		if fs.IsNotExist(err) || fs.IsErrCaseConflict(err) {
			err = nil
			dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateDeleteDir}
		}
		return
	}

	if err = f.deleteDirOnDisk(file.Name, scanChan); err != nil {
		return
	}

	dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateDeleteDir}
}

// deleteFile attempts to delete the given file
func (f *sendReceiveFolder) deleteFile(file protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string, contexts ...context.Context) {
	cur, hasCur, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
	if err != nil {
		f.newPullError(file.Name, fmt.Errorf("delete file: %w", err))
		return
	}
	f.deleteFileWithCurrent(file, cur, hasCur, dbUpdateChan, scanChan, contexts...)
}

func (f *sendReceiveFolder) deleteFileWithCurrent(file, cur protocol.FileInfo, hasCur bool, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string, contexts ...context.Context) {
	defer f.lockSourceMutation()()
	// Used in the defer closure below, updated by the function body. Take
	// care not declare another err.
	var err error

	f.sl.Debug("Deleting file or symlink", slogutil.FilePath(file.Name))

	f.evLogger.Log(events.ItemStarted, map[string]string{
		"folder": f.folderID,
		"item":   file.Name,
		"type":   "file",
		"action": "delete",
	})

	defer func() {
		kind := "file"
		if file.IsSymlink() {
			kind = "symlink"
		}
		if err != nil {
			f.newPullError(file.Name, fmt.Errorf("delete file: %w", err))
			slog.Info("Failed to delete "+kind, f.LogAttr(), file.LogAttr(), slogutil.Error(err))
		} else {
			slog.Info("Deleted "+kind, f.LogAttr(), file.LogAttr())
		}
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"folder": f.folderID,
			"item":   file.Name,
			"error":  events.Error(err),
			"type":   "file",
			"action": "delete",
		})
	}()

	ctx := context.Background()
	if len(contexts) != 0 {
		ctx = contexts[0]
	}
	if err = f.checkRenameSourceDeletion(ctx, file, cur, hasCur); err != nil {
		return
	}
	if err = f.checkToBeDeleted(file, cur, hasCur, scanChan); err != nil {
		if fs.IsNotExist(err) || fs.IsErrCaseConflict(err) {
			err = nil
			dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateDeleteFile}
		}
		return
	}

	// We are asked to delete a file, but what we have on disk and in db
	// is a directory. Something is wrong here, should probably not happen.
	if cur.IsDirectory() {
		err = errUnexpectedDirOnFileDel
		return
	}

	switch {
	case file.InConflictWith(cur) && !cur.IsSymlink():
		// If the delete constitutes winning a conflict, we move the file to
		// a conflict copy instead of doing the delete
		err = f.inWritableDir(func(name string) error {
			return f.moveForConflict(name, file.ModifiedBy.String(), scanChan)
		}, cur.Name)

	case f.versioner != nil && !cur.IsSymlink():
		// If we have a versioner, use that to move the file away
		err = f.inWritableDir(f.versioner.Archive, file.Name)

	default:
		// Delete the file
		err = f.inWritableDir(f.mtimefs.Remove, file.Name)
	}

	if err != nil {
		// Archive/conflict errors can refer to a different path. Never
		// interpret those errors as proof that the source is absent.
		if f.versioner != nil && !cur.IsSymlink() || file.InConflictWith(cur) && !cur.IsSymlink() {
			return
		}
		err = f.confirmRemoval(file.Name, err)
	}
	if err == nil {
		dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateDeleteFile}
	}
}

// renameFile attempts to rename an existing file to a destination
// and set the right attributes on it.
func (f *sendReceiveFolder) renameFile(ctx context.Context, cur, source, target protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) (err error) {
	defer f.lockSourceMutation()()
	attemptID := nextFileIndexAttempt.Add(1)
	indexStatus := "not_installed"
	var journalKey string
	f.evLogger.Log(events.ItemStarted, map[string]any{
		"attemptID":    attemptID,
		"attemptEpoch": fileIndexAttemptEpoch,
		"folder":       f.folderID,
		"item":         source.Name,
		"type":         "file",
		"action":       "delete",
	})
	f.evLogger.Log(events.ItemStarted, map[string]any{
		"attemptID":    attemptID,
		"attemptEpoch": fileIndexAttemptEpoch,
		"folder":       f.folderID,
		"item":         target.Name,
		"type":         "file",
		"action":       "update",
	})

	defer func() {
		if indexStatus != "pending" && journalKey != "" {
			indexStatus = "install_unconfirmed"
		}
		if err != nil {
			slog.Info("Failed to rename file", f.LogAttr(), target.LogAttr(), slog.String("from", source.Name), slogutil.Error(err))
		} else {
			slog.Info("Renamed file", f.LogAttr(), target.LogAttr(), slog.String("from", source.Name))
		}
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"attemptID":    attemptID,
			"attemptEpoch": fileIndexAttemptEpoch,
			"folder":       f.folderID,
			"item":         source.Name,
			"error":        events.Error(err),
			"indexStatus":  indexStatus,
			"type":         "file",
			"action":       "delete",
		})
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"attemptID":    attemptID,
			"attemptEpoch": fileIndexAttemptEpoch,
			"folder":       f.folderID,
			"item":         target.Name,
			"error":        events.Error(err),
			"indexStatus":  indexStatus,
			"type":         "file",
			"action":       "update",
		})
	}()

	f.sl.Debug("Taking rename shortcut", "from", source.Name, "to", target.Name)

	// Check that source is compatible with what we have in the DB
	if err = f.checkToBeDeleted(source, cur, true, scanChan); err != nil {
		return err
	}
	// Check that the target corresponds to what we have in the DB
	curTarget, ok, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, target.Name)
	if err != nil {
		return err
	}
	switch stat, serr := f.mtimefs.Lstat(target.Name); {
	case serr != nil:
		var caseErr *fs.CaseConflictError
		switch {
		case errors.As(serr, &caseErr):
			if caseErr.Real != source.Name {
				err = serr
				break
			}
			fallthrough // This is a case only rename
		case fs.IsNotExist(serr):
			if !ok || curTarget.IsDeleted() {
				break
			}
			scanChan <- target.Name
			err = errModified
		default:
			// We can't check whether the file changed as compared to the db,
			// do not delete.
			err = serr
		}
	case !ok:
		// Target appeared from nowhere
		scanChan <- target.Name
		err = errModified
	default:
		var fi protocol.FileInfo
		if fi, err = scanner.CreateFileInfo(stat, target.Name, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter); err == nil {
			if !fi.IsEquivalentOptional(curTarget, protocol.FileInfoComparison{
				ModTimeWindow:   f.modTimeWindow,
				IgnorePerms:     f.IgnorePerms,
				IgnoreBlocks:    true,
				IgnoreFlags:     protocol.LocalAllFlags,
				IgnoreOwnership: !f.SyncOwnership,
				IgnoreXattrs:    !f.SyncXattrs,
			}) {
				// Target changed
				scanChan <- target.Name
				err = errModified
			}
		}
	}
	if err != nil {
		return err
	}

	// A matching indexed BlocksHash is only a hint. Check the actual
	// source against the requested strong block vector before any move.
	verified, err := f.verifyRenameContent(ctx, source.Name, target)
	if err != nil {
		scanChan <- source.Name
		return err
	}

	tempName := fs.TempName(target.Name)
	if _, statErr := f.mtimefs.Lstat(tempName); !fs.IsNotExist(statErr) {
		if statErr == nil {
			return errors.New("rename shortcut would replace existing temporary file")
		}
		return statErr
	}
	if f.ComputeWeakHashes() {
		target = inheritWeakHints(target, cur)
	}
	var finishSource func(bool) error
	if !strings.EqualFold(source.Name, target.Name) || source.Name == target.Name ||
		filepath.Dir(source.Name) != filepath.Dir(target.Name) || (ok && !curTarget.IsDeleted()) {
		return errors.New("unsupported case-only rename basis")
	}

	if f.versioner != nil {
		now := time.Now()
		archiveFS, archiveName, err := versioner.ReplacementArchiveLocation(f.versioner, source.Name, now)
		if err != nil {
			return err
		}
		if archiveName != osutil.NativeFilename(source.Name) {
			if _, err := archiveFS.Lstat(archiveName); !fs.IsNotExist(err) {
				if err == nil {
					err = fs.ErrExist
				}
				return fmt.Errorf("case-only rename archive collision: %w", err)
			}
		}
		sourceID, err := fs.InstallObjectIdentity(f.mtimefs, source.Name, verified)
		if err != nil {
			return err
		}
		intent := installIntent{
			AttemptID: attemptID, AttemptEpoch: fileIndexAttemptEpoch,
			Target: target, Basis: curTarget, HasBasis: ok, Temp: tempName,
			Rename: &installCaseRename{SourceBasis: cur, SourceDeleted: source,
				Archive: &installRenameArchive{SourceID: sourceID, Path: archiveName, URI: archiveFS.URI(), Type: archiveFS.Type(), At: now, CopyPending: true}},
		}
		journalKey, err = f.persistInstallIntent(intent)
		if err != nil {
			return err
		}
		recordCreated := func(info fs.FileInfo) error {
			id, err := fs.InstallObjectIdentity(f.mtimefs, tempName, info)
			if err != nil {
				return err
			}
			intent.PreparedID = id
			_, err = f.persistInstallIntent(intent)
			return err
		}
		if err := osutil.CopyNoReplaceRecorded(f.CopyRangeMethod.ToFS(), f.mtimefs, f.mtimefs, source.Name, tempName, recordCreated, func(size int64) error {
			if size != verified.Size() || size != cur.Size {
				return errModified
			}
			return f.checkRenameCopySpace(tempName, size)
		}); err != nil {
			return err
		}
		copied, err := f.verifyRenameContent(ctx, tempName, target)
		if err != nil {
			return err
		}
		if err := checkTempSnapshot(f.mtimefs, source.Name, verified); err != nil {
			return err
		}
		id, err := fs.InstallObjectIdentity(f.mtimefs, tempName, copied)
		if err != nil {
			return err
		}
		if id != intent.PreparedID {
			return errors.New("case-only rename copy identity changed")
		}
		intent.Rename.Archive.CopyPending = false
		journalKey, err = f.persistInstallIntent(intent)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := checkTempSnapshot(f.mtimefs, source.Name, verified); err != nil {
			return err
		}
		if err := checkTempSnapshot(f.mtimefs, tempName, copied); err != nil {
			return err
		}
		err = f.inWritableDir(func(name string) error {
			var archiveErr error
			finishSource, archiveErr = versioner.ArchiveForReplacementAt(f.versioner, name, now)
			return archiveErr
		}, source.Name)
		// The versioner may use a separate case cache or a common-root
		// filesystem for the move, even when it returns an error.
		fs.InvalidateCaseCache(f.mtimefs)
		if err != nil {
			return err
		}
		// Verify the exact archive before publishing the new spelling.
		if _, err := verifyCaseRenameContent(ctx, f.ID, archiveFS, archiveName, cur); err != nil {
			return err
		}
		verified = copied
	} else {
		// A single physical object moves through source, temporary and
		// target. Retain a durable record before the first move.
		if err = checkTempSnapshot(f.mtimefs, source.Name, verified); err != nil {
			return err
		}
		id, idErr := fs.InstallObjectIdentity(f.mtimefs, source.Name, verified)
		if idErr != nil {
			return idErr
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		journalKey, err = f.persistInstallIntent(installIntent{
			AttemptID: attemptID, AttemptEpoch: fileIndexAttemptEpoch,
			Target: target, Basis: curTarget, HasBasis: ok, Temp: tempName, PreparedID: id,
			Rename: &installCaseRename{SourceBasis: cur, SourceDeleted: source},
		})
		if err == nil {
			err = checkTempSnapshot(f.mtimefs, source.Name, verified)
		}
		if err == nil {
			err = f.renameForInstallation(source.Name, tempName, nil)
		}
		// Do not guess a rollback after a partial install. The folder
		// recovery barrier reconciles the recorded object on the next pass.
	}
	if err != nil {
		return err
	}

	// The file was renamed, so we have handled both the necessary delete
	// of the source and the creation of the target temp file. Fix-up the metadata,
	// update the local index of the target file and rename from temp to real name.

	pair := &renameIndexReceipt{
		attemptID: attemptID, source: source.Name, target: target.Name,
		blocks: len(target.Blocks) * (target.BlockSize() / protocol.MinBlockSize),
		bytes:  target.Size, outcomes: make(map[string]string, 2), journalKey: journalKey, finishArchive: finishSource,
	}
	receipt := &fileIndexReceipt{attemptID: attemptID, rename: pair}
	if err = f.performFinishSourceLocked(target, curTarget, ok, tempName, dbUpdateChan, scanChan, receipt, nil, verified); err != nil {
		if !receipt.installed.IsZero() {
			indexStatus = "pending"
			// The target job was submitted before deferred replacement
			// cleanup failed. Resolve the other part without a tombstone.
			dbUpdateChan <- dbUpdateJob{file: source, receipt: receipt, receiptOnly: true}
		}
		return err
	}

	indexStatus = "pending"
	dbUpdateChan <- dbUpdateJob{file: source, jobType: dbUpdateDeleteFile, receipt: receipt}

	return nil
}

// verifyRenameContent checks the complete strong block vector and returns
// the actual object snapshot. The caller must recheck it before moving it.
// This does not provide exclusion against concurrent external writers.
func (f *sendReceiveFolder) verifyRenameContent(ctx context.Context, name string, target protocol.FileInfo) (fs.FileInfo, error) {
	return verifyCaseRenameContent(ctx, f.ID, f.mtimefs, name, target)
}

func (f *sendReceiveFolder) checkRenameCopySpace(name string, size int64) error {
	if size < 0 {
		return errModified
	}
	if f.MinDiskFree.BaseValue() <= 0 {
		return nil
	}
	usage, err := f.mtimefs.Usage(filepath.Dir(name))
	if err != nil {
		return err
	}
	if uint64(size) > usage.Free || (f.MinDiskFree.Percentage() && usage.Total == 0) {
		return errors.New("insufficient space for case-only rename copy")
	}
	usage.Free -= uint64(size)
	return config.CheckFreeSpace(f.MinDiskFree, usage)
}

func verifyCaseRenameContent(ctx context.Context, folderID string, filesystem fs.Filesystem, name string, target protocol.FileInfo) (fs.FileInfo, error) {
	if len(target.Encrypted) != 0 {
		return nil, errors.New("cannot verify encrypted rename shortcut as plaintext")
	}
	blocks, info, err := scanner.HashTemporaryFile(ctx, folderID, filesystem, name, target.BlockSize(), nil)
	if err != nil {
		return nil, err
	}
	if info == nil || !info.IsRegular() || info.Size() != target.Size {
		return nil, fmt.Errorf("%w: rename source size or type changed", errModified)
	}
	if target.Size != 0 || len(target.Blocks) != 0 {
		if len(blocks) != len(target.Blocks) {
			return nil, fmt.Errorf("%w: rename source block count changed", errModified)
		}
		for i, block := range blocks {
			want := target.Blocks[i]
			if block.Offset != want.Offset || block.Size != want.Size || !bytes.Equal(block.Hash, want.Hash) {
				return nil, fmt.Errorf("%w: rename source SHA-256 mismatch at block %d", errModified, i)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkTempSnapshot(filesystem, name, info); err != nil {
		return nil, err
	}
	return info, nil
}

// This is the flow of data and events here, I think...
//
// +-----------------------+
// |                       | - - - - > ItemStarted
// |      handleFile       | - - - - > ItemFinished (on shortcuts)
// |                       |
// +-----------------------+
//             |
//             | copyChan (copyBlocksState; unless shortcut taken)
//             |
//             |    +-----------------------+
//             |    | +-----------------------+
//             +--->| |                       |
//                  | |     copierRoutine     |
//                  +-|                       |
//                    +-----------------------+
//                                |
//                                | pullChan (sharedPullerState)
//                                |
//                                |   +-----------------------+
//                                |   | +-----------------------+
//                                +-->| |                       |
//                                    | |     pullerRoutine     |
//                                    +-|                       |
//                                      +-----------------------+
//                                                  |
//                                                  | finisherChan (sharedPullerState)
//                                                  |
//                                                  |   +-----------------------+
//                                                  |   |                       |
//                                                  +-->|    finisherRoutine    | - - - - > ItemFinished
//                                                      |                       |
//                                                      +-----------------------+

// handleFile queues the copies and pulls as necessary for a single new or
// changed file.
func (f *sendReceiveFolder) handleFile(ctx context.Context, file protocol.FileInfo, copyChan chan<- copyBlocksState) error {
	return f.handleFileWithGenerationCheck(ctx, file, copyChan, false)
}

func (f *sendReceiveFolder) handleFileWithGenerationCheck(ctx context.Context, file protocol.FileInfo, copyChan chan<- copyBlocksState, verifyGeneration bool, bumped ...bool) error {
	return f.handleFileWithPipeline(ctx, file, copyChan, verifyGeneration, nil, bumped...)
}

func (f *sendReceiveFolder) handleFileWithPipeline(ctx context.Context, file protocol.FileInfo, copyChan chan<- copyBlocksState, verifyGeneration bool, lease *rollingFileLease, bumped ...bool) (retErr error) {
	attemptID := nextFileIndexAttempt.Add(1)
	f.evLogger.Log(events.ItemStarted, map[string]any{
		"folder": f.folderID, "item": file.Name, "type": "file", "action": "update", "attemptID": attemptID, "attemptEpoch": fileIndexAttemptEpoch,
	})
	defer func() {
		if retErr != nil {
			f.evLogger.Log(events.ItemFinished, map[string]any{
				"folder": f.folderID, "item": file.Name, "type": "file", "action": "update",
				"attemptID": attemptID, "attemptEpoch": fileIndexAttemptEpoch, "indexStatus": "not_installed", "error": events.Error(retErr),
			})
		}
	}()
	curFile, hasCurFile, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, file.Name)
	if err != nil {
		return err
	}

	if lease != nil {
		if err := checkPullGeneration(ctx, f.model.sdb, f.folderID, file, curFile, hasCurFile); err != nil {
			return err
		}
	}

	have, _ := blockDiff(curFile.Blocks, file.Blocks)

	tempName := fs.TempName(file.Name)

	collectWeak := f.ComputeWeakHashes()
	file.Blocks = slices.Clone(file.Blocks)
	populateOffsets(file.Blocks)
	if err := protocol.ValidatePullBlockDescriptors(file, f.Type == config.FolderTypeReceiveEncrypted); err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	blocks := append([]protocol.BlockInfo{}, file.Blocks...)
	reused := make([]int, 0, len(file.Blocks))
	var tempInfo fs.FileInfo
	inspectStart := time.Now()

	if f.Type != config.FolderTypeReceiveEncrypted {
		blocks, reused, tempInfo, err = f.reuseBlocks(ctx, blocks, reused, file, tempName, lease)
		if err != nil {
			return fmt.Errorf("checking temporary file: %w", err)
		}
	} else {
		// Encrypted blocks cannot be verified locally. Retain the existing
		// no-reuse policy, but do not discard anything on a stat failure.
		info, statErr := f.mtimefs.Lstat(tempName)
		if statErr == nil {
			if !info.IsRegular() {
				return errors.New("temporary path is not a regular file")
			}
			tempInfo = fs.PhysicalFileInfo(info)
		} else if !fs.IsNotExist(statErr) {
			return fmt.Errorf("checking encrypted temporary file: %w", statErr)
		}
	}

	// Reorder and validate reusable ownership before deleting or publishing
	// the temporary file. A rejected state never reaches Register.
	blocks = f.blockPullReorderer.Reorder(blocks)
	s := newSharedPullerState(file, f.mtimefs, f.folderID, tempName, blocks, reused, f.IgnorePerms || file.NoPermissions, hasCurFile, curFile, !f.DisableSparseFiles, !f.DisableFsync)
	if err := s.failed(); err != nil {
		return err
	}
	s.rollingInspectTime = time.Since(inspectStart)
	if lease != nil {
		// Credit only verified positions in the existing temporary file.
		// Account for all outstanding reservations on the same target volume.
		lease.accepted(s.acceptedBytes)
		parent := filepath.Dir(tempName)
		lease.setVolume(rollingVolumeKey(f.mtimefs, parent))
		if err := f.checkRollingSpace(lease, parent); err != nil {
			return err
		}
	}

	// The sharedpullerstate will know which flags to use when opening the
	// temp file depending if we are reusing any blocks or not.
	if err := ctx.Err(); err != nil {
		return err
	}
	if tempInfo != nil && len(reused) == 0 {
		if err := checkTempSnapshot(f.mtimefs, tempName, tempInfo); err != nil {
			return err
		}
		// Only discard a known existing, successfully inspected temp
		// without usable blocks. An interrupted or failed inspection
		// returns above, preserving all previously downloaded data.
		unlock, err := lease.lockIO(ctx)
		if err != nil {
			return err
		}
		// Directory preparation may change the object at this name.
		// Verify inside inWritableDir, after its preparation and directly
		// before removal. This is not an atomic compare-and-remove.
		err = f.inWritableDir(func(name string) error {
			if err := checkTempSnapshot(f.mtimefs, name, tempInfo); err != nil {
				return err
			}
			return f.mtimefs.Remove(name)
		}, tempName)
		unlock()
		if err != nil && !fs.IsNotExist(err) {
			return fmt.Errorf("removing unused temporary file: %w", err)
		}
	}

	s.checkTempObject = true
	s.tempInitial = tempInfo
	if verifyGeneration {
		s.enableRollingTrace()
	}
	if collectWeak && hasMissingWeakHashes(file.Blocks) {
		s.collectWeak = true
		s.weakHashes = make([]uint32, len(file.Blocks))
		s.weakComputed = make([]bool, len(file.Blocks))
	}

	f.sl.DebugContext(ctx, "Handling file", slogutil.FilePath(file.Name), "blocksToCopy", len(blocks), "reused", len(reused))

	cs := copyBlocksState{
		sharedPullerState: s,
		blocks:            blocks,
		have:              len(have),
	}

	s.verifyGeneration = verifyGeneration
	s.rollingLease = lease
	s.rollingBumped = len(bumped) > 0 && bumped[0]
	s.bindFileContext(ctx, attemptID)
	s.startProducer()
	select {
	case copyChan <- cs:
		return nil
	case <-ctx.Done():
		// Nothing was published; no copier, ticket, writer or progress
		// registration exists. Balance ItemStarted here.
		s.fail(ctx.Err())
		s.releaseProducer()
		s.stopFileContext()
		return ctx.Err()
	}
}

func (f *sendReceiveFolder) reuseBlocks(ctx context.Context, blocks []protocol.BlockInfo, reused []int, file protocol.FileInfo, tempName string, leases ...*rollingFileLease) ([]protocol.BlockInfo, []int, fs.FileInfo, error) {
	// Check for an old temporary file which might have some blocks we could
	// reuse. An absent file is not the same as a failed hash.
	collectMissing := f.ComputeWeakHashes() && hasMissingWeakHashes(file.Blocks)
	var target []protocol.BlockInfo
	if collectMissing {
		target = file.Blocks
	}
	hashTemp := func() ([]protocol.BlockInfo, fs.FileInfo, error) {
		return scanner.HashTemporaryFile(ctx, f.ID, f.mtimefs, tempName, file.BlockSize(), target)
	}
	tempBlocks, info, err := hashTemp()
	if err != nil {
		if caseErr, ok := errors.AsType[*fs.CaseConflictError](err); ok {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, err
			}
			var lease *rollingFileLease
			if len(leases) > 0 {
				lease = leases[0]
			}
			unlock, lockErr := lease.lockIO(ctx)
			if lockErr != nil {
				return nil, nil, nil, lockErr
			}
			rerr := f.mtimefs.Rename(caseErr.Real, tempName)
			unlock()
			if rerr != nil {
				return nil, nil, nil, rerr
			}
			tempBlocks, info, err = hashTemp()
		}
	}
	if err != nil {
		return nil, nil, nil, err
	}
	if info == nil {
		return blocks, reused, nil, nil
	}
	if err := checkTempSnapshot(f.mtimefs, tempName, info); err != nil {
		return nil, nil, nil, err
	}

	// A reusable position must have the same geometry and strong hash.
	blocks = blocks[:0]
	for i, block := range file.Blocks {
		ok := i < len(tempBlocks) && tempBlocks[i].Offset == block.Offset &&
			tempBlocks[i].Size == block.Size && bytes.Equal(tempBlocks[i].Hash, block.Hash)
		if !ok {
			blocks = append(blocks, block)
		} else {
			reused = append(reused, i)
			if collectMissing && block.WeakHash == 0 && i < len(tempBlocks) {
				temp := tempBlocks[i]
				if temp.WeakHashLocal && temp.Offset == block.Offset && temp.Size == block.Size && bytes.Equal(temp.Hash, block.Hash) {
					file.Blocks[i].WeakHash = temp.WeakHash
					file.Blocks[i].WeakHashLocal = true
				}
			}
		}
	}

	return blocks, reused, info, nil
}

// blockDiff returns lists of common and missing (to transform src into tgt)
// blocks. Both block lists must have been created with the same block size.
func blockDiff(src, tgt []protocol.BlockInfo) ([]protocol.BlockInfo, []protocol.BlockInfo) {
	if len(tgt) == 0 {
		return nil, nil
	}

	if len(src) == 0 {
		// Copy the entire file
		return nil, tgt
	}

	have := make([]protocol.BlockInfo, 0, len(src))
	need := make([]protocol.BlockInfo, 0, len(tgt))

	for i := range tgt {
		if i >= len(src) {
			return have, append(need, tgt[i:]...)
		}
		if !bytes.Equal(tgt[i].Hash, src[i].Hash) {
			// Copy differing block
			need = append(need, tgt[i])
		} else {
			have = append(have, tgt[i])
		}
	}

	return have, need
}

// populateOffsets sets the Offset field on each block
func populateOffsets(blocks []protocol.BlockInfo) {
	var offset int64
	for i := range blocks {
		blocks[i].Offset = offset
		offset += int64(blocks[i].Size)
	}
}

// shortcutFile sets file metadata, when that's the only thing that has
// changed.
func (f *sendReceiveFolder) shortcutFile(file, curFile protocol.FileInfo, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	defer f.lockSourceMutation()()
	f.sl.Debug("Taking metadata shortcut", slogutil.FilePath(file.Name))

	attemptID := nextFileIndexAttempt.Add(1)
	f.evLogger.Log(events.ItemStarted, map[string]any{
		"attemptID":    attemptID,
		"attemptEpoch": fileIndexAttemptEpoch,
		"folder":       f.folderID,
		"item":         file.Name,
		"type":         "file",
		"action":       "metadata",
	})

	var err error
	indexStatus := "not_installed"
	defer func() {
		if err != nil {
			slog.Info("Failed to update file metadata", f.LogAttr(), file.LogAttr(), slogutil.Error(err))
		} else {
			slog.Info("Updated file metadata", f.LogAttr(), file.LogAttr())
		}
		f.evLogger.Log(events.ItemFinished, map[string]any{
			"attemptID":    attemptID,
			"attemptEpoch": fileIndexAttemptEpoch,
			"indexStatus":  indexStatus,
			"folder":       f.folderID,
			"item":         file.Name,
			"error":        events.Error(err),
			"type":         "file",
			"action":       "metadata",
		})
	}()

	f.queue.Done(file.Name)

	info, err := f.mtimefs.Lstat(file.Name)
	if fs.IsNotExist(err) {
		scanChan <- file.Name
		err = errModified
	} else if err == nil {
		err = f.scanIfItemChanged(file.Name, info, curFile, true, false, scanChan)
	}
	if err != nil {
		f.newPullError(file.Name, fmt.Errorf("shortcut file (checking existing file): %w", err))
		return
	}

	if err = f.checkRenameSourceDeletion(context.Background(), file, curFile, true); err != nil {
		f.newPullError(file.Name, fmt.Errorf("shortcut file (checking protected source): %w", err))
		return
	}
	if !f.IgnorePerms && !file.NoPermissions {
		if err = f.mtimefs.Chmod(file.Name, fs.FileMode(file.Permissions&0o777)); err != nil {
			f.newPullError(file.Name, fmt.Errorf("shortcut file (setting permissions): %w", err))
			return
		}
	}

	if err = f.setPlatformData(&file, file.Name); err != nil {
		f.newPullError(file.Name, fmt.Errorf("shortcut file (setting metadata): %w", err))
		return
	}

	// Still need to re-write the trailer with the new encrypted fileinfo.
	if f.Type == config.FolderTypeReceiveEncrypted {
		err = inWritableDir(func(path string) error {
			fd, err := f.mtimefs.OpenFile(path, fs.OptReadWrite, 0o666)
			if err != nil {
				return err
			}
			defer fd.Close()
			trailerSize, err := writeEncryptionTrailer(file, fd)
			if err != nil {
				return err
			}
			file.EncryptionTrailerSize = int(trailerSize)
			file.Size += trailerSize
			return fd.Truncate(file.Size)
		}, f.mtimefs, file.Name, true)
		if err != nil {
			f.newPullError(file.Name, fmt.Errorf("writing encrypted file trailer: %w", err))
			return
		}
	}

	if err = f.setInstalledMtime(file); err != nil {
		f.newPullError(file.Name, fmt.Errorf("shortcut file (setting modification time): %w", err))
		return
	}

	if f.ComputeWeakHashes() {
		file = inheritWeakHints(file, curFile)
	}
	indexStatus = "pending"
	dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateShortcutFile, receipt: &fileIndexReceipt{
		attemptID: attemptID, installed: time.Now(), metadata: true,
	}}
}

func (f *sendReceiveFolder) blockReuseFilesystems() map[string]fs.Filesystem {
	if !f.CrossFolderBlockReuse {
		return nil
	}
	folders := make(map[string]fs.Filesystem)
	for id, cfg := range f.model.cfg.Folders() {
		if id != f.ID && cfg.BlockIndexing && cfg.CrossFolderBlockReuse {
			folders[id] = cfg.Filesystem()
		}
	}
	return folders
}

// copierRoutine reads copierStates until the in channel closes and performs
// the relevant copies when possible, or passes it to the puller routine.
func (f *sendReceiveFolder) copierRoutine(ctx context.Context, in <-chan copyBlocksState, pullChan chan<- pullBlockState, out chan<- *sharedPullerState, iterations ...*rollingIteration) {
	var iter *rollingIteration
	if len(iterations) > 0 {
		iter = iterations[0]
	} else {
		// Standalone copier tests own their own iteration and coordinator.
		iter = &rollingIteration{coord: newRollingCoordinator(time.Now)}
		defer iter.sealAndWait()
	}
	otherFolderFilesystems := f.blockReuseFilesystems()

	for state := range in {
		ctx := state.workContext(ctx)
		nativeStart := time.Now()
		// Reused positions must not be advertised before verifying that
		// the writer still names the object that supplied their hashes.
		if state.checkTempObject && state.reused > 0 {
			if _, err := state.tempFile(); err != nil {
				state.fail(err)
				if state.releaseProducer() {
					out <- state.sharedPullerState
				}
				continue
			}
		}
		if f.Type != config.FolderTypeReceiveEncrypted {
			f.model.progressEmitter.Register(state.sharedPullerState)
		}

		f.setState(FolderSyncing) // Does nothing if already FolderSyncing

		// Every miss, including a short tail or absent weak hint, waits
		// until Finder has made its decision. OFF retains the old pipeline.
		rolling := state.rollingLease != nil || (f.WeakHashEnabled(state.file.Size) && state.hasCurFile &&
			state.curFile.Type == protocol.FileInfoTypeFile && !state.curFile.IsDeleted() && !state.curFile.IsInvalid())
		var pending []protocol.BlockInfo
		if rolling {
			pending = state.blocks[:0]
		}
	blocks:
		for _, block := range state.blocks {
			select {
			case <-ctx.Done():
				state.fail(fmt.Errorf("folder stopped: %w", ctx.Err()))
				break blocks
			default:
			}

			// receive-encrypted folders only deal with encrypted block hashes
			if f.Type == config.FolderTypeReceiveEncrypted && len(block.Hash) != protocol.EncryptedBlockHashSize {
				state.fail(fmt.Errorf("expected %d-byte encrypted hash, got %d bytes", protocol.EncryptedBlockHashSize, len(block.Hash)))
				break blocks
			}

			if block.Size == 0 {
				// Copying zero bytes is a no-op.
				if !state.acceptCopy(block, pullerZero) {
					break blocks
				}
				continue
			}

			if !f.DisableSparseFiles && state.reused == 0 && block.IsEmpty() {
				// The block is a block of all zeroes, and we are not reusing
				// a temp file, so there is no need to do anything with it.
				// If we were reusing a temp file and had this block to copy,
				// it would be because the block in the temp file was *not* a
				// block of all zeroes, so then we should not skip it.

				// Only accept a hole after the temporary file has been
				// opened and successfully prepared to the required size.
				if _, err := state.tempFile(); err != nil {
					break blocks
				}
				if !state.acceptCopyResult(block, state.zeroPullResult(block)) {
					break blocks
				}
				continue
			}

			if f.copyBlock(ctx, block, state, otherFolderFilesystems) {
				continue
			}

			if state.failed() != nil {
				break
			}

			if rolling {
				pending = append(pending, block)
				continue
			}

			state.recordRollingReason(block, traceInapplicable, false)
			if !dispatchPull(ctx, state.sharedPullerState, block, pullChan) {
				break blocks
			}
		}

		if !rolling {
			metricRollingDecisions.WithLabelValues("disabled_or_ineligible").Inc()
		} else if len(pending) == 0 {
			metricRollingDecisions.WithLabelValues("no_targets").Inc()
		} else if state.failed() != nil || ctx.Err() != nil {
			metricRollingDecisions.WithLabelValues("file_failed").Inc()
		}
		state.rollingNativeTime = time.Since(nativeStart)
		if len(pending) > 0 && state.failed() == nil && ctx.Err() == nil {
			if f.offerRolling(ctx, iter, state, pending, pullChan, out) {
				// The detached worker now owns the file and the suffix.
				continue
			}
		}
		// If there are no blocks to pull/copy, we still need the temporary file in place.
		if len(state.blocks) == 0 {
			_, err := state.tempFile()
			if err != nil {
				state.fail(err)
			}
		}

		state.rollingLease.releasePreparation()
		if err := ctx.Err(); err != nil {
			state.fail(err)
		}
		if state.releaseProducer() {
			out <- state.sharedPullerState
		}
	}
}

// A reserved but unsent ticket is retired by its producer on cancellation.
func dispatchPull(ctx context.Context, s *sharedPullerState, block protocol.BlockInfo, out chan<- pullBlockState) bool {
	ctx = s.workContext(ctx)
	ticket, err := s.reserveTicket(ctx, block)
	if err != nil {
		s.fail(err)
		return false
	}
	select {
	case out <- ticket:
		return true
	case <-ctx.Done():
		s.fail(ctx.Err())
		// The producer still owns the state, so this cannot elect a finisher.
		s.completeTicket(ctx, ticket, pullResult{})
		return false
	}
}

// Returns true when the block was successfully copied.
func (f *sendReceiveFolder) copyBlock(ctx context.Context, block protocol.BlockInfo, state copyBlocksState, otherFolderFilesystems map[string]fs.Filesystem) bool {
	// Most native misses never open a source. Do not acquire (and clear)
	// a potentially large pooled buffer until a candidate is readable.
	var buf []byte
	getBuffer := func() []byte {
		if buf == nil {
			buf = protocol.BufferPool.Get(block.Size)
		}
		return buf
	}
	defer func() {
		if buf != nil {
			protocol.BufferPool.Put(buf)
		}
	}()

	// Check for the block in the current version of the file
	if idx, ok := state.curFileBlocks[string(block.Hash)]; ok {
		if result := f.copyBlockFromFile(ctx, state.curFile.Name, state.curFile.Blocks[idx].Offset, state, f.mtimefs, block, getBuffer, f.ID); result.ok {
			result.source = pullerNativeOrigin
			return state.acceptCopyResult(block, result)
		}
		if state.failed() != nil {
			return false
		}
	}

	if f.folder.BlockIndexing {
		// Hope that it's usually in the same folder, so start with that
		// one. Also possibly more efficient copy (same filesystem).
		if f.copyBlockFromFolder(ctx, f.ID, block, state, f.mtimefs, getBuffer) {
			return true
		}
		if state.failed() != nil {
			return false
		}
	}

	for folderID, ffs := range otherFolderFilesystems {
		if f.copyBlockFromFolder(ctx, folderID, block, state, ffs, getBuffer) {
			return true
		}
		if state.failed() != nil {
			return false
		}
	}

	return false
}

// Returns true when the block was successfully copied.
// getBuffer returns a reusable buffer sized for this block.
func (f *sendReceiveFolder) copyBlockFromFolder(ctx context.Context, folderID string, block protocol.BlockInfo, state copyBlocksState, ffs fs.Filesystem, getBuffer func() []byte) bool {
	candidates, err := itererr.Collect(f.model.sdb.AllLocalBlocksWithHash(folderID, block.Hash))
	if err != nil {
		// We just ignore this and continue pulling instead (though there's
		// a good chance that will fail too, if the DB is unhealthy).
		f.sl.DebugContext(ctx, "Failed to get block information from database", "blockHash", block.Hash, slogutil.FilePath(state.file.Name), slogutil.Error(err))
		return false
	}

	for _, e := range candidates {
		result := f.copyBlockFromFile(ctx, e.FileName, e.Offset, state, ffs, block, getBuffer, folderID)
		if !result.ok {
			if state.failed() != nil {
				return false
			}
			continue
		}

		if folderID == f.ID && e.FileName == state.file.Name {
			result.source = pullerNativeOrigin
		}
		return state.acceptCopyResult(block, result)
	}

	return false
}

// Returns an unpublished result of the local write.
// getBuffer returns a reusable buffer sized for this block.
func (f *sendReceiveFolder) copyBlockFromFile(ctx context.Context, srcName string, srcOffset int64, state copyBlocksState, ffs fs.Filesystem, block protocol.BlockInfo, getBuffer func() []byte, sourceFolder ...string) pullResult {
	folderID := f.ID
	if len(sourceFolder) > 0 {
		folderID = sourceFolder[0]
	}
	gate := f.model.sourceObservationGate(folderID)
	gate.RLock()
	locked := true
	defer func() {
		if locked {
			gate.RUnlock()
		}
	}()
	fd, err := ffs.Open(srcName)
	if err != nil {
		f.sl.DebugContext(ctx, "Failed to open source file for block copy", slogutil.FilePath(srcName), "blockHash", block.Hash, slogutil.Error(err))
		return pullResult{}
	}
	defer fd.Close()

	buf := getBuffer()
	if err := readExactAt(fd, buf, srcOffset); err != nil {
		f.sl.DebugContext(ctx, "Failed to read block from file", slogutil.FilePath(srcName), "blockHash", block.Hash, slogutil.Error(err))
		return pullResult{}
	}

	// Hash is not SHA256 as it's an encrypted hash token. In that
	// case we can't verify the block integrity so we'll take it on
	// trust. (The other side can and will verify.)
	if f.Type != config.FolderTypeReceiveEncrypted {
		if err := f.verifyBuffer(buf, block); err != nil {
			f.sl.DebugContext(ctx, "Failed to verify block buffer", slogutil.Error(err))
			if protectErr := f.protectObservedSource(folderID, srcName, srcOffset, block, state.file.Name); protectErr != nil {
				state.fail(protectErr)
			}
			return pullResult{}
		}
	}

	gate.RUnlock()
	locked = false

	dstFd, err := state.tempFile()
	if err != nil {
		// State is already marked as failed when an error is returned here.
		return pullResult{}
	}

	// For plaintext, always write the exact bytes already verified above.
	// A system CopyRange may reread a changed source (or operate on a
	// broader extent); verifying the original buffer does not attest to
	// that write. Standard already uses the verified buffer, so there is
	// no extra I/O on the default path. Retain the encrypted policy.
	buffered := f.Type != config.FolderTypeReceiveEncrypted ||
		f.CopyRangeMethod == config.CopyRangeMethodStandard ||
		(state.collectWeak && block.Size > 0 && block.WeakHash == 0)
	if !buffered {
		err = f.withLimiter(ctx, func() error {
			dstFd.mut.Lock()
			defer dstFd.mut.Unlock()
			return fs.CopyRange(f.CopyRangeMethod.ToFS(), fd, dstFd.fd, srcOffset, block.Offset, int64(block.Size))
		})
	} else {
		err = f.limitedWriteAt(ctx, dstFd, buf, block.Offset)
	}
	if err != nil {
		state.fail(fmt.Errorf("dst write: %w", err))
		return pullResult{}
	}
	// CopyRange may read the source again; only the buffered path can attest
	// that the same verified bytes were written.
	if buffered {
		return state.verifiedBlockResult(block, buf, pullerNativeOther)
	}
	return pullResult{ok: true, source: pullerNativeOther}
}

func (*sendReceiveFolder) verifyBuffer(buf []byte, block protocol.BlockInfo) error {
	if len(buf) != block.Size {
		return fmt.Errorf("length mismatch %d != %d", len(buf), block.Size)
	}

	hash := sha256.Sum256(buf)
	if !bytes.Equal(hash[:], block.Hash) {
		return fmt.Errorf("hash mismatch %x != %x", hash, block.Hash)
	}

	return nil
}

func (f *sendReceiveFolder) pullerRoutine(ctx context.Context, in <-chan pullBlockState, out chan<- *sharedPullerState) {
	requestLimiter := semaphore.New(f.PullerMaxPendingKiB * 1024)
	var wg sync.WaitGroup

	for state := range in {
		if state == nil || state.sharedPullerState == nil || !state.beginTicket(state) {
			continue
		}
		ctx := state.workContext(ctx)
		if err := ctx.Err(); err != nil {
			state.fail(err)
		}
		if state.failed() != nil {
			finishPullTicket(ctx, state, out, pullResult{})
			continue
		}

		f.setState(FolderSyncing) // Does nothing if already FolderSyncing

		// The requestLimiter limits how many pending block requests we have
		// ongoing at any given time, based on the size of the blocks
		// themselves.

		bytes := state.block.Size

		if bytes == 0 {
			// Pulling zero bytes is a no-op.
			finishPullTicket(ctx, state, out, state.zeroPullResult(state.block))
			continue
		}

		if err := requestLimiter.TakeWithContext(ctx, bytes); err != nil {
			state.fail(err)
			finishPullTicket(ctx, state, out, pullResult{})
			continue
		}

		// Cancellation can race with admission. Return the acquired permit
		// before retiring the ticket, even when no request is started.
		if err := ctx.Err(); err != nil || state.failed() != nil {
			state.fail(err)
			requestLimiter.Give(bytes)
			finishPullTicket(ctx, state, out, pullResult{})
			continue
		}

		wg.Go(func() {
			result := f.pullBlock(ctx, state)
			requestLimiter.Give(bytes)
			finishPullTicket(ctx, state, out, result)
		})
	}
	wg.Wait()
}

func finishPullTicket(ctx context.Context, state pullBlockState, out chan<- *sharedPullerState, result pullResult) {
	if state.completeTicket(ctx, state, result) {
		out <- state.sharedPullerState
	}
}

func (f *sendReceiveFolder) pullBlock(ctx context.Context, state pullBlockState) (result pullResult) {
	ctx = state.workContext(ctx)
	if err := ctx.Err(); err != nil || state.failed() != nil {
		state.fail(err)
		return
	}
	// Get an fd to the temporary file. Technically we don't need it until
	// after fetching the block, but if we run into an error here there is
	// no point in issuing the request to the network.
	fd, err := state.tempFile()
	if err != nil {
		return
	}
	if err := ctx.Err(); err != nil || state.failed() != nil {
		state.fail(err)
		return
	}

	if state.block.IsEmpty() {
		// There is no need to request a block of all zeroes. Pretend we
		// requested it and handled it correctly.
		if state.reused != 0 || f.DisableSparseFiles {
			// We are reusing a file (contents apparently weren't all-zeroes
			// previously), or sparse files are disabled, so we need to
			// actually write the block.
			zeroes := make([]byte, state.block.Size)
			err = f.limitedWriteAt(ctx, fd, zeroes, state.block.Offset)
		}
		if err != nil {
			state.fail(fmt.Errorf("save: %w", err))
		} else {
			result = state.zeroPullResult(state.block)
		}
		return
	}

	var lastError error
	candidates := f.model.blockAvailability(f.FolderConfiguration, state.file, state.block)
loop:
	for {
		select {
		case <-ctx.Done():
			state.fail(fmt.Errorf("folder stopped: %w", ctx.Err()))
			break loop
		default:
		}

		// Select the least busy device to pull the block from. If we found no
		// feasible device at all, fail the block (and in the long run, the
		// file).
		found := activity.leastBusy(candidates)
		if found == -1 {
			if lastError != nil {
				state.fail(fmt.Errorf("pull: %w", lastError))
			} else {
				state.fail(fmt.Errorf("pull: %w", errNoDevice))
			}
			break
		}

		selected := candidates[found]
		candidates[found] = candidates[len(candidates)-1]
		candidates = candidates[:len(candidates)-1]

		// Fetch the block, while marking the selected device as in use so that
		// leastBusy can select another device when someone else asks.
		activity.using(selected)
		var buf []byte
		blockNo := state.index
		state.mut.Lock()
		state.activeRequests++
		state.updated = time.Now()
		state.mut.Unlock()
		requestCtx, cancel := rollingRequestContext(ctx, state.rollingLease != nil)
		requestStart := time.Now()
		buf, lastError = f.model.RequestGlobal(requestCtx, selected.ID, f.folderID, state.file.Name, blockNo, state.block.Offset, state.block.Size, state.block.Hash, selected.FromTemporary)
		if state.rollingLease != nil {
			state.rollingRequestNanos.Add(int64(time.Since(requestStart)))
		}
		lastError = rollingRequestError(ctx, requestCtx, lastError)
		cancel()
		state.mut.Lock()
		state.activeRequests--
		state.updated = time.Now()
		state.mut.Unlock()
		activity.done(selected)
		if err := ctx.Err(); err != nil || state.failed() != nil {
			state.fail(err)
			break
		}
		if lastError != nil {
			f.sl.DebugContext(ctx, "Block request returned error", slogutil.FilePath(state.file.Name), "offset", state.block.Offset, "size", state.block.Size, "device", selected.ID.Short(), slogutil.Error(lastError))
			continue
		}

		// Verify that the received block matches the desired hash, if not
		// try pulling it from another device. For receive-encrypted
		// folders, the hash is not SHA256 as it's an encrypted hash token.
		// In that case we can't verify the block integrity so we'll take it
		// on trust. (The other side can and will verify.)
		verifyStart := time.Now()
		if len(buf) != state.block.Size {
			lastError = fmt.Errorf("length mismatch %d != %d", len(buf), state.block.Size)
		} else if f.Type != config.FolderTypeReceiveEncrypted {
			lastError = f.verifyBuffer(buf, state.block)
		}
		if state.rollingLease != nil {
			state.rollingVerifyNanos.Add(int64(time.Since(verifyStart)))
		}
		if lastError != nil {
			f.sl.DebugContext(ctx, "Block hash mismatch", slogutil.FilePath(state.file.Name), "offset", state.block.Offset, "size", state.block.Size)
			continue
		}

		if err := ctx.Err(); err != nil || state.failed() != nil {
			state.fail(err)
			break
		}

		// Save the block data we got from the cluster
		if state.rollingLease != nil {
			waitStart := time.Now()
			err = f.withLimiter(ctx, func() error {
				state.rollingWriteWaitNanos.Add(int64(time.Since(waitStart)))
				writeStart := time.Now()
				defer func() { state.rollingWriteNanos.Add(int64(time.Since(writeStart))) }()
				return writeExactAt(fd, buf, state.block.Offset)
			})
		} else {
			err = f.limitedWriteAt(ctx, fd, buf, state.block.Offset)
		}
		if err != nil {
			state.fail(fmt.Errorf("save: %w", err))
		} else {
			result = state.verifiedPullResult(state.block, buf)
		}
		break
	}
	return
}

func (f *sendReceiveFolder) performFinish(file, curFile protocol.FileInfo, hasCurFile bool, tempName string, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) error {
	return f.performFinishWithReceipt(file, curFile, hasCurFile, tempName, dbUpdateChan, scanChan, nil, nil)
}

func (f *sendReceiveFolder) performFinishWithReceipt(file, curFile protocol.FileInfo, hasCurFile bool, tempName string, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string, receipt *fileIndexReceipt, beforeInstall func() error, tempInfo ...fs.FileInfo) error {
	defer f.lockSourceMutation()()
	return f.performFinishSourceLocked(file, curFile, hasCurFile, tempName, dbUpdateChan, scanChan, receipt, beforeInstall, tempInfo...)
}

// performFinishSourceLocked requires the caller to hold the source mutation
// gate. Rename and recovery already hold it across the entire transaction.
func (f *sendReceiveFolder) performFinishSourceLocked(file, curFile protocol.FileInfo, hasCurFile bool, tempName string, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string, receipt *fileIndexReceipt, beforeInstall func() error, tempInfo ...fs.FileInfo) (retErr error) {
	checkTemp := func(path string) error {
		if len(tempInfo) == 0 {
			return nil
		}
		return checkTempSnapshot(f.mtimefs, path, tempInfo[0])
	}
	if err := checkTemp(tempName); err != nil {
		return err
	}
	// Set the correct permission bits on the new file
	if !f.IgnorePerms && !file.NoPermissions {
		if err := f.mtimefs.Chmod(tempName, fs.FileMode(file.Permissions&0o777)); err != nil {
			return fmt.Errorf("setting permissions: %w", err)
		}
	}

	// Set file xattrs and ownership.
	if err := f.setPlatformData(&file, tempName); err != nil {
		return fmt.Errorf("setting metadata: %w", err)
	}

	var transition *installTypeTransition
	var preserved *installPreservedBasis
	dependencyCtx := context.Background()
	if receipt != nil && receipt.dependencyContext != nil {
		dependencyCtx = receipt.dependencyContext
	}
	// Persist the intent before the first mutation of the final path.
	// The record survives a failed Update or process restart.
	recordIntent := func() error {
		if receipt == nil || receipt.rename != nil {
			// Case-only rename records its pair before moving the source.
			return nil
		}
		intent := installIntent{AttemptID: receipt.attemptID, AttemptEpoch: fileIndexAttemptEpoch,
			Target: file, Basis: curFile, HasBasis: hasCurFile, Temp: tempName, Transition: transition, Preserved: preserved}
		if transition != nil {
			intent.PreparedID = transition.TempID
		} else if f.Type != config.FolderTypeReceiveEncrypted {
			info, err := f.mtimefs.Lstat(tempName)
			if err != nil {
				return err
			}
			if !info.IsRegular() {
				return errors.New("non-regular installation temporary")
			}
			intent.PreparedID, err = fs.InstallObjectIdentity(f.mtimefs, tempName, info)
			if err != nil {
				return fmt.Errorf("identifying installation temporary: %w", err)
			}
		}
		key, err := f.persistInstallIntent(intent)
		if err == nil {
			receipt.journalKey = key
		}
		return err
	}

	var existing fs.FileInfo
	var finishOld func(bool) error
	var installed bool
	defer func() {
		if finishOld != nil {
			if !installed && preserved != nil && !preserved.Conflict &&
				preserved.ArchiveID != "" && preserved.ArchiveID != preserved.SourceID {
				// A cross-volume rollback would create a new identity not
				// covered by the durable install intent. Keep both proven
				// objects for normal recovery instead.
				return
			}
			retErr = errors.Join(retErr, finishOld(installed))
		}
	}()
	if stat, err := f.mtimefs.Lstat(file.Name); err == nil {
		// There is an old file or directory already in place. We need to
		// handle that.

		if err := f.scanIfItemChanged(file.Name, stat, curFile, hasCurFile, false, scanChan); err != nil {
			return fmt.Errorf("checking existing file: %w", err)
		}
		if stat.IsRegular() {
			if err := f.checkRenameSourceDeletion(dependencyCtx, file, curFile, hasCurFile); err != nil {
				return err
			}
		}

		if beforeInstall != nil {
			if err := beforeInstall(); err != nil {
				return err
			}
		}

		if err := checkTemp(tempName); err != nil {
			return err
		}

		// A directory may still contain descendants queued for deletion at
		// the end of this pull iteration. Inspect it without deleting even
		// disposable children; a normal deferral must not leave an intent.
		if receipt != nil && receipt.rename == nil && !stat.IsRegular() {
			if !stat.IsDir() && !stat.IsSymlink() {
				return errors.New("unsupported installation basis type")
			}
			if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(file.Name)); err != nil {
				return err
			}
			var children []installDependentChild
			if stat.IsDir() {
				if err := f.inspectDirReplacement(file.Name, scanChan, true); err != nil {
					if !errors.Is(err, errDirNotEmpty) || receipt.dependencyContext == nil {
						return fmt.Errorf("preflighting directory replacement: %w", err)
					}
					var planErr error
					children, planErr = f.planDirectoryDependencies(dependencyCtx, file, curFile, tempName, scanChan)
					if planErr != nil {
						return fmt.Errorf("preflighting directory replacement: %w", errors.Join(err, planErr))
					}
				}
			}
			basisID, err := fs.InstallObjectIdentity(f.mtimefs, file.Name, stat)
			if err != nil {
				return fmt.Errorf("identifying replacement basis: %w", err)
			}
			tmp, err := f.mtimefs.Lstat(tempName)
			if err != nil {
				return err
			}
			if !tmp.IsRegular() {
				return errors.New("non-regular replacement temporary")
			}
			tempID, err := fs.InstallObjectIdentity(f.mtimefs, tempName, tmp)
			if err != nil {
				return err
			}
			transition = &installTypeTransition{BasisID: basisID, TempID: tempID, Children: children}
		}

		conflict := !curFile.IsDirectory() && !curFile.IsSymlink() && file.InConflictWith(curFile)
		keepConflict := conflict && !isConflict(curFile.Name) && f.MaxConflicts != 0
		keepArchive := !conflict && !curFile.IsDirectory() && !curFile.IsSymlink() && f.versioner != nil
		conflictPath := ""
		now := time.Now()
		if keepConflict {
			conflictPath = conflictName(curFile.Name, file.ModifiedBy.String())
		}
		// Plan the exact preserved object before any destructive operation.
		// External versioners do not expose a durable archive location.
		if receipt != nil && receipt.rename == nil && stat.IsRegular() &&
			f.Type != config.FolderTypeReceiveEncrypted && (keepConflict || keepArchive) {
			var archiveFS fs.Filesystem
			var archivePath string
			if keepConflict {
				archiveFS, archivePath = f.mtimefs, conflictPath
			} else {
				archiveFS, archivePath, err = versioner.ReplacementArchiveLocation(f.versioner, curFile.Name, now)
				if err != nil && f.Versioning.Type != "external" {
					return err
				}
			}
			if archiveFS != nil {
				sourceID, err := fs.InstallObjectIdentity(f.mtimefs, file.Name, stat)
				if err != nil {
					return err
				}
				preserved = &installPreservedBasis{
					Conflict: keepConflict, Path: archivePath, URI: archiveFS.URI(),
					Type: archiveFS.Type(), At: now, SourceID: sourceID,
				}
				if previous, err := archiveFS.Lstat(archivePath); err == nil {
					preserved.PreviousID, err = fs.InstallObjectIdentity(archiveFS, archivePath, previous)
					if err != nil {
						return err
					}
				} else if !fs.IsNotExist(err) {
					return err
				}
			}
		}
		if transition != nil && len(transition.Children) > 0 {
			if err := checkPullGeneration(dependencyCtx, f.db, f.folderID, file, curFile, true); err != nil {
				return err
			}
		}
		if err := recordIntent(); err != nil {
			return err
		}
		switch {
		case keepConflict:
			finishOld, err = f.stageConflictForReplacement(curFile.Name, conflictPath, scanChan)
		case keepArchive:
			err = f.inWritableDir(func(name string) error {
				var archiveErr error
				finishOld, archiveErr = versioner.ArchiveForReplacementAt(f.versioner, name, now, preserved != nil)
				return archiveErr
			}, curFile.Name)
		case stat.IsRegular():
			// Rename over the old regular file, without removing it first.
			// This also covers a conflict with retention disabled.
			existing = fs.PhysicalFileInfo(stat)
		case transition != nil:
			// Keep the intent across any uncertain removal. The preflight
			// above is read-only; only this branch may mutate the old item.
			if len(transition.Children) > 0 {
				intent := installIntent{Target: file, Basis: curFile, HasBasis: true, Temp: tempName, Transition: transition}
				err = f.removeDirectoryDependencies(dependencyCtx, intent, func(deleted protocol.FileInfo) error {
					kind := dbUpdateDeleteFile
					if deleted.IsDirectory() {
						kind = dbUpdateDeleteDir
					}
					select {
					case dbUpdateChan <- dbUpdateJob{file: deleted, jobType: kind}:
						return nil
					case <-dependencyCtx.Done():
						return dependencyCtx.Err()
					}
				})
			} else if err = f.checkInstallObject(file.Name, transition.BasisID); err == nil && stat.IsDir() {
				err = f.inspectDirReplacement(file.Name, scanChan, false)
			}
			if err == nil {
				err = f.checkInstallObject(file.Name, transition.BasisID)
			}
			if err == nil {
				err = f.inWritableDir(f.mtimefs.Remove, file.Name)
			}
			if err == nil {
				if _, checkErr := f.mtimefs.Lstat(file.Name); !fs.IsNotExist(checkErr) {
					if checkErr == nil {
						checkErr = errors.New("replacement basis still exists")
					}
					err = checkErr
				}
			}
		default:
			// Existing shortcut and callers without a durable receipt.
			err = f.deleteItemOnDisk(curFile, scanChan)
		}
		if err != nil {
			return fmt.Errorf("preparing old item for replacement: %w", err)
		}
		if preserved != nil {
			// Seal the identity of the actual preserved object before
			// installing the target. Cross-volume copies get a new ID.
			archiveFS := f.mtimefs
			if !preserved.Conflict {
				var archivePath string
				archiveFS, archivePath, err = versioner.ReplacementArchiveLocation(f.versioner, curFile.Name, now)
				if err != nil {
					return err
				}
				if archivePath != preserved.Path || archiveFS.URI() != preserved.URI || archiveFS.Type() != preserved.Type {
					return errors.New("preserved archive location changed")
				}
			}
			info, err := archiveFS.Lstat(preserved.Path)
			if err != nil {
				return err
			}
			if !info.IsRegular() || info.Size() != curFile.Size {
				return errors.New("preserved archive geometry changed")
			}
			preserved.ArchiveID, err = fs.InstallObjectIdentity(archiveFS, preserved.Path, info)
			if err != nil {
				return err
			}
			if preserved.Conflict && preserved.ArchiveID != preserved.SourceID ||
				preserved.PreviousID != "" && preserved.ArchiveID == preserved.PreviousID && preserved.ArchiveID != preserved.SourceID {
				return errors.New("preserved archive identity unconfirmed")
			}
			if err := checkTemp(tempName); err != nil {
				return err
			}
			if err := recordIntent(); err != nil {
				return err
			}
		}
	} else if !fs.IsNotExist(err) {
		return fmt.Errorf("checking existing file: %w", err)
	} else {
		if beforeInstall != nil {
			if err := beforeInstall(); err != nil {
				return err
			}
		}
		if receipt != nil && receipt.verifyGeneration && hasCurFile && !curFile.IsDeleted() &&
			!curFile.IsInvalid() && curFile.Type == protocol.FileInfoTypeFile {
			return fmt.Errorf("%w: indexed destination disappeared", errRollingBasisModified)
		}
		if err := recordIntent(); err != nil {
			return err
		}
	}

	// Replace the original content with the new one. If it didn't work,
	// leave the temp file in place for reuse.
	if err := checkTemp(tempName); err != nil {
		return err
	}
	if transition != nil {
		if len(transition.Children) > 0 {
			if err := dependencyCtx.Err(); err != nil {
				return err
			}
		}
		if err := f.checkInstallObject(tempName, transition.TempID); err != nil {
			return err
		}
	}
	if err := f.renameForInstallation(tempName, file.Name, existing); err != nil {
		return fmt.Errorf("replacing file: %w", err)
	}

	if err := checkTemp(file.Name); err != nil {
		return fmt.Errorf("file installed but identity unconfirmed: %w", err)
	}
	if transition != nil {
		if err := f.checkInstallObject(file.Name, transition.TempID); err != nil {
			return err
		}
	}
	installed = true
	// A failed metadata update is a partial installation, not a success.
	if err := f.setInstalledMtime(file); err != nil {
		return fmt.Errorf("file installed but timestamp update failed: %w", err)
	}

	// Record the updated file in the index.
	if receipt != nil {
		receipt.cleanupArchive = preserved != nil && !preserved.Conflict
		receipt.installed = time.Now()
		f.sl.Info("File installed", slogutil.FilePath(file.Name), "attemptID", receipt.attemptID, "attemptEpoch", fileIndexAttemptEpoch, "indexStatus", "pending")
	}
	dbUpdateChan <- dbUpdateJob{file: file, jobType: dbUpdateHandleFile, receipt: receipt}
	return nil
}

// renameForInstallation is a same-filesystem move. Do not use
// RenameOrCopy here: on Windows its target preparation removes the old file.
func (f *sendReceiveFolder) renameForInstallation(from, to string, existing fs.FileInfo) (retErr error) {
	if existing == nil {
		if _, err := f.mtimefs.Lstat(to); !fs.IsNotExist(err) {
			if err != nil {
				return err
			}
			return errors.New("installation destination appeared")
		}
	} else {
		if err := checkTempSnapshot(f.mtimefs, to, existing); err != nil {
			return err
		}
		if build.IsWindows && existing.Mode()&0o200 == 0 {
			mode := existing.Mode() & fs.ModePerm
			if err := f.mtimefs.Chmod(to, mode|0o200); err != nil {
				return err
			}
			defer func() {
				if retErr != nil && checkTempSnapshot(f.mtimefs, to, existing) == nil {
					retErr = errors.Join(retErr, f.mtimefs.Chmod(to, mode))
				}
			}()
		}
	}
	return f.inWritableDir(func(name string) error {
		return f.mtimefs.Rename(from, name)
	}, to)
}

// Retain a conflict until installation completes. If installation fails,
// restore the old name only if no new item has appeared there.
func (f *sendReceiveFolder) stageConflictForReplacement(name, conflict string, scanChan chan<- string) (func(bool) error, error) {
	if _, err := f.mtimefs.Lstat(conflict); !fs.IsNotExist(err) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("conflict destination already exists")
	}
	before, err := f.mtimefs.Lstat(name)
	if err != nil {
		return nil, err
	}
	if err := f.inWritableDir(func(string) error {
		return f.mtimefs.Rename(name, conflict)
	}, name); err != nil {
		return nil, err
	}
	return func(installed bool) error {
		if !installed {
			if err := checkTempSnapshot(f.mtimefs, conflict, before); err != nil {
				return err
			}
			return f.renameForInstallation(conflict, name, nil)
		}
		metricFolderConflictsTotal.WithLabelValues(f.ID).Inc()
		if f.MaxConflicts > -1 {
			matches := existingConflicts(name, f.mtimefs)
			// Never expire the just-preserved object while the install
			// receipt may still be pending. Trim older copies instead.
			matches = slices.DeleteFunc(matches, func(match string) bool { return match == conflict })
			keep := max(0, f.MaxConflicts-1)
			if len(matches) > keep {
				slices.SortFunc(matches, func(a, b string) int {
					return strings.Compare(b, a)
				})
				for _, match := range matches[keep:] {
					if err := f.mtimefs.Remove(match); err != nil {
						f.sl.Debug("Failed to remove extra conflict copy", slogutil.Error(err))
					}
				}
			}
		}
		if scanChan != nil {
			scanChan <- conflict
		}
		return nil
	}, nil
}

func (f *sendReceiveFolder) finisherRoutine(ctx context.Context, in <-chan *sharedPullerState, dbUpdateChan chan<- dbUpdateJob, scanChan chan<- string) {
	for state := range in {
		if closed, err := state.finalClose(); closed {
			f.sl.DebugContext(ctx, "Closing temp file", slogutil.FilePath(state.file.Name))
			if state.verifyGeneration {
				trace := state.rollingTraceSnapshot()
				status := "captured"
				if trace == "" {
					status = "UNKNOWN"
				}
				queueRollingLog(f.sl, "Rolling Adler-32 positions", "file", state.file.Name,
					"attemptID", state.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
					"traceStatus", status, "traceV1", trace, "blocks", len(state.file.Blocks),
					"blockSize", state.file.BlockSize(), "size", state.file.Size)
			}

			f.queue.Done(state.file.Name)
			// A committed file must no longer contribute completed temporary
			// bytes to the folder's remaining-need estimate. Retire progress
			// before publishing any index job, not after a fast flush.
			if f.Type != config.FolderTypeReceiveEncrypted {
				f.model.progressEmitter.Deregister(state)
			}

			var receipt *fileIndexReceipt
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				receipt = &fileIndexReceipt{attemptID: state.attemptID, verifyGeneration: state.verifyGeneration, dependencyContext: ctx, rollingLease: state.rollingLease}
				state.mut.RLock()
				receipt.reused = state.reused
				receipt.copied = state.copyTotal
				receipt.pulled = state.pullTotal
				receipt.origin = state.copyOrigin
				receipt.shifted = state.copyOriginShifted
				receipt.sources = state.sources
				receipt.minBlocks = state.file.BlockSize() / protocol.MinBlockSize
				state.mut.RUnlock()
				beforeInstall := func() error {
					// finalClose has retired fileCtx; the iteration context
					// remains live until the actual installation completes.
					if state.verifyGeneration {
						return checkPullGeneration(ctx, f.model.sdb, f.folderID, state.file, state.curFile, state.hasCurFile)
					}
					return ctx.Err()
				}
				if state.checkTempObject {
					err = f.performFinishWithReceipt(state.finishedFile(), state.curFile, state.hasCurFile, state.tempName, dbUpdateChan, scanChan, receipt, beforeInstall, state.tempFinal)
				} else {
					err = f.performFinishWithReceipt(state.finishedFile(), state.curFile, state.hasCurFile, state.tempName, dbUpdateChan, scanChan, receipt, beforeInstall)
				}
			}

			// An obsolete attempt can fail before finalClose, e.g. inside Finder.
			if errors.Is(err, errPullGenerationChanged) {
				f.SchedulePull()
			}
			if errors.Is(err, errRollingBasisModified) && scanChan != nil {
				scanChan <- state.file.Name
			}
			if err != nil {
				f.newPullError(state.file.Name, fmt.Errorf("finishing: %w", err))
			}

			event := map[string]any{
				"folder": f.folderID,
				"item":   state.file.Name,
				"error":  events.Error(err),
				"type":   "file",
				"action": "update",
			}
			event["attemptID"] = state.attemptID
			event["attemptEpoch"] = fileIndexAttemptEpoch
			event["indexStatus"] = "not_installed"
			if err == nil && receipt != nil {
				event["indexStatus"] = "pending"
			} else if receipt != nil && receipt.journalKey != "" {
				event["indexStatus"] = "install_unconfirmed"
			}
			f.evLogger.Log(events.ItemFinished, event)
			if state.rollingLease != nil {
				queueRollingLog(f.sl, "Rolling Adler-32 transfer", "file", state.file.Name, "attemptID", state.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
					"requestMs", time.Duration(state.rollingRequestNanos.Load()).Milliseconds(), "verifyMs", time.Duration(state.rollingVerifyNanos.Load()).Milliseconds(),
					"writeWaitMs", time.Duration(state.rollingWriteWaitNanos.Load()).Milliseconds(), "writeMs", time.Duration(state.rollingWriteNanos.Load()).Milliseconds(),
					"closeMs", state.rollingCloseTime.Milliseconds())
			}
			// The installed file still counts until the DB worker resolves its
			// receipt. On an earlier failure no successful receipt owns it.
			if err != nil {
				state.rollingLease.close()
			}
		}
	}
}

// Moves the given filename to the front of the job queue
func (f *sendReceiveFolder) BringToFront(filename string) {
	f.queue.BringToFront(filename)
}

func (f *sendReceiveFolder) Jobs(page, perpage int) ([]string, []string, int) {
	return f.queue.Jobs(page, perpage)
}

// dbUpdaterRoutine aggregates db updates and commits them in batches no
// larger than 1000 items, and no more delayed than 2 seconds.
func (f *sendReceiveFolder) dbUpdaterRoutine(dbUpdateChan <-chan dbUpdateJob, scanChan chan<- string, cancel context.CancelFunc) (int, error) {
	const maxBatchTime = 2 * time.Second

	changed := 0
	var firstErr error
	changedDirs := make(map[string]struct{})
	found := false
	var lastFile protocol.FileInfo
	var receipts []*fileIndexReceipt
	tick := time.NewTicker(maxBatchTime)
	defer tick.Stop()
	fail := func(err error) {
		if err == nil || firstErr != nil {
			return
		}
		firstErr = err
		cancel()
		tick.Stop()
	}
	batch := NewFileInfoBatch(func(files []protocol.FileInfo) error {
		if !f.DisableFsync {
			f.fsyncDirs(changedDirs)
		}
		clear(changedDirs)

		// All updates to file/folder objects that originated remotely
		// (across the network) use this call to updateLocals
		committed, err := f.updateLocalsFromPullingResult(files)
		// Cancel before any logging, receipt resolution or potentially
		// blocking scan notification.
		fail(err)
		if committed {
			changed += len(files)
		}
		status := "committed"
		if err != nil {
			status = "commit_unconfirmed"
			if committed {
				status = "committed_notify_failed"
			}
		}
		for i, receipt := range receipts {
			f.resolveIndexReceipt(files[i], receipt, status, err)
			if committed && receipt != nil && receipt.verifyGeneration {
				// Keep the confirmed installed version and arrange another
				// pull if the global target has moved during installation.
				if stale, checkErr := installedGenerationObsolete(f.db, f.folderID, files[i]); stale || checkErr != nil {
					f.SchedulePull()
					if checkErr != nil {
						f.sl.Warn("Checking installed generation", slogutil.FilePath(files[i].Name), slogutil.Error(checkErr))
					}
				}
			}
			// Keep the durable intent until the committed index has also
			// been announced. A restart can then replay the wakeup even
			// if GetDeviceSequence failed in the original process.
			if receipt != nil && receipt.rename != nil {
				pair := receipt.rename
				if pair.journalKey != "" && pair.outcomes[pair.source] == "committed" && pair.outcomes[pair.target] == "committed" {
					if clearErr := f.db.DeleteKV(pair.journalKey); clearErr != nil {
						fail(clearErr)
						err = errors.Join(err, clearErr)
					} else {
						pair.journalKey = ""
						if pair.finishArchive != nil {
							if finishErr := pair.finishArchive(true); finishErr != nil {
								f.sl.Warn("Finishing rename archive", slogutil.Error(finishErr))
							}
							pair.finishArchive = nil
						}
					}
				}
			}
			if committed && status == "committed" && receipt != nil && receipt.journalKey != "" {
				if receipt.cleanupArchive {
					if cleanupErr := f.recordReplacementCleanup(files[i].Name); cleanupErr != nil {
						fail(cleanupErr)
						err = errors.Join(err, cleanupErr)
						continue
					}
				}
				if clearErr := f.db.DeleteKV(receipt.journalKey); clearErr != nil {
					fail(clearErr)
					err = errors.Join(err, clearErr)
				}
			}
		}
		clear(receipts)
		receipts = receipts[:0]
		if err != nil {
			f.sl.Warn("Local index batch failed", "status", status, "items", len(files), slogutil.Error(err))
			for _, file := range files {
				scanChan <- file.Name
			}
			return err
		}

		if found {
			f.ReceivedFile(lastFile.Name, lastFile.IsDeleted())
			found = false
		}

		return nil
	})

loop:
	for {
		select {
		case job, ok := <-dbUpdateChan:
			if !ok {
				break loop
			}
			if job.receiptOnly {
				f.resolveIndexReceipt(job.file, job.receipt, "index_skipped", nil)
				continue
			}
			if firstErr != nil {
				// Drain producers after a failed flush. Never append to a failed batch.
				f.resolveIndexReceipt(job.file, job.receipt, "index_skipped", firstErr)
				if job.jobType != dbUpdateInvalidate {
					scanChan <- job.file.Name
				}
				continue
			}

			switch job.jobType {
			case dbUpdateHandleFile, dbUpdateShortcutFile:
				changedDirs[filepath.Dir(job.file.Name)] = struct{}{}
			case dbUpdateHandleDir:
				changedDirs[job.file.Name] = struct{}{}
			case dbUpdateHandleSymlink, dbUpdateInvalidate:
				// fsyncing symlinks is only supported by MacOS
				// and invalidated files are db only changes -> no sync
			}

			// For some reason we seem to care about file deletions and
			// content modification, but not about metadata and dirs/symlinks.
			if !job.file.IsInvalid() && job.jobType&(dbUpdateHandleFile|dbUpdateDeleteFile) != 0 {
				found = true
				lastFile = job.file
			}

			job.file.Sequence = 0

			batch.Append(job.file)
			receipts = append(receipts, job.receipt)
			fail(batch.FlushIfFull())

		case <-tick.C:
			if firstErr == nil {
				fail(batch.Flush())
			}
		}
	}

	if firstErr == nil {
		fail(batch.Flush())
	}
	return changed, firstErr
}

// resolveIndexReceipt runs once per submitted receipt in the database worker.
func (f *sendReceiveFolder) resolveIndexReceipt(file protocol.FileInfo, receipt *fileIndexReceipt, status string, err error) {
	if receipt == nil {
		return
	}
	if receipt.rename != nil {
		f.resolveRenameIndexReceipt(file, receipt.rename, status)
		return
	}
	if receipt.resolved {
		return
	}
	receipt.resolved = true
	defer receipt.rollingLease.close()
	f.sl.Info("File index result", slogutil.FilePath(file.Name), "attemptID", receipt.attemptID, "attemptEpoch", fileIndexAttemptEpoch, "indexStatus", status, "elapsedMs", time.Since(receipt.installed).Milliseconds(), "sourcesV1", receipt.sources, slogutil.Error(err))
	f.evLogger.Log(events.ItemIndexResult, map[string]any{
		"folder": f.folderID, "item": file.Name, "attemptID": receipt.attemptID, "attemptEpoch": fileIndexAttemptEpoch,
		"indexStatus": status, "error": events.Error(err), "sourcesV1": receipt.sources,
	})
	if receipt.metadata {
		return
	}
	if status == "committed" || status == "committed_notify_failed" {
		slog.Info("Synced file", f.LogAttr(), file.LogAttr(), slog.Group("blocks", slog.Int("local", receipt.reused+receipt.copied), slog.Int("download", receipt.pulled)))
	}
	if status != "committed" && status != "committed_notify_failed" {
		return
	}
	n := receipt.minBlocks
	blockStatsMut.Lock()
	blockStats["total"] += (receipt.reused + receipt.copied + receipt.pulled) * n
	blockStats["reused"] += receipt.reused * n
	blockStats["pulled"] += receipt.pulled * n
	blockStats["copyOrigin"] += receipt.origin * n
	blockStats["copyElsewhere"] += (receipt.copied - receipt.origin) * n
	blockStatsMut.Unlock()
}

// A rename is counted only when both index jobs are confirmed, even if
// the database flushes them separately. No network or native-copy tally
// is fabricated for this shortcut.
func (f *sendReceiveFolder) resolveRenameIndexReceipt(file protocol.FileInfo, pair *renameIndexReceipt, status string) {
	if _, exists := pair.outcomes[file.Name]; exists {
		return
	}
	pair.outcomes[file.Name] = status
	if len(pair.outcomes) != 2 {
		return
	}
	confirmed := func(s string) bool { return s == "committed" || s == "committed_notify_failed" }
	source, target := pair.outcomes[pair.source], pair.outcomes[pair.target]
	result := "commit_unconfirmed"
	if confirmed(source) && confirmed(target) {
		result = "committed"
		if source != "committed" || target != "committed" {
			result = "committed_notify_failed"
		}
		blockStatsMut.Lock()
		blockStats["total"] += pair.blocks
		blockStats["renamed"] += pair.blocks
		blockStatsMut.Unlock()
	} else if confirmed(source) || confirmed(target) {
		result = "partial_commit"
	}
	f.sl.Info("Rename index result", "from", pair.source, "to", pair.target, "attemptID", pair.attemptID, "attemptEpoch", fileIndexAttemptEpoch,
		"indexStatus", result, "sourceStatus", source, "targetStatus", target)
	f.evLogger.Log(events.ItemIndexResult, map[string]any{
		"folder": f.folderID, "item": pair.target, "from": pair.source, "attemptID": pair.attemptID, "attemptEpoch": fileIndexAttemptEpoch,
		"indexStatus": result, "sourceStatus": source, "targetStatus": target, "renamedBytes": pair.bytes,
	})
}

func (f *sendReceiveFolder) fsyncDirs(changedDirs map[string]struct{}) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, f.Copiers)
	for dir := range changedDirs {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			fd, err := f.mtimefs.Open(dir)
			if err != nil {
				f.sl.Debug("Fsync failed", slogutil.FilePath(dir), slogutil.Error(err))
				return
			}
			if err := fd.Sync(); err != nil {
				f.sl.Debug("Fsync failed", slogutil.FilePath(dir), slogutil.Error(err))
			}
			fd.Close()
		})
	}
	wg.Wait()
}

// pullScannerRoutine aggregates paths to be scanned after pulling. The scan is
// scheduled once when scanChan is closed (scanning can not happen during pulling).
func (f *sendReceiveFolder) pullScannerRoutine(ctx context.Context, scanChan <-chan string) {
	toBeScanned := make(map[string]struct{})

	for path := range scanChan {
		toBeScanned[path] = struct{}{}
	}

	if len(toBeScanned) != 0 {
		scanList := make([]string, 0, len(toBeScanned))
		for path := range toBeScanned {
			slog.DebugContext(ctx, "Scheduling scan after pulling", slogutil.FilePath(path))
			scanList = append(scanList, path)
		}
		f.Scan(scanList)
	}
}

func (f *sendReceiveFolder) moveForConflict(name, lastModBy string, scanChan chan<- string) error {
	if isConflict(name) {
		f.sl.Info("Conflict on existing conflict copy; not copying again", slogutil.FilePath(name))
		if err := f.mtimefs.Remove(name); err != nil && !fs.IsNotExist(err) {
			return fmt.Errorf("%s: %w", contextRemovingOldItem, err)
		}
		return nil
	}

	if f.MaxConflicts == 0 {
		if err := f.mtimefs.Remove(name); err != nil && !fs.IsNotExist(err) {
			return fmt.Errorf("%s: %w", contextRemovingOldItem, err)
		}
		return nil
	}

	metricFolderConflictsTotal.WithLabelValues(f.ID).Inc()
	newName := conflictName(name, lastModBy)
	err := f.mtimefs.Rename(name, newName)
	if fs.IsNotExist(err) {
		// We were supposed to move a file away but it does not exist. Either
		// the user has already moved it away, or the conflict was between a
		// remote modification and a local delete. In either way it does not
		// matter, go ahead as if the move succeeded.
		err = nil
	}
	if f.MaxConflicts > -1 {
		matches := existingConflicts(name, f.mtimefs)
		if len(matches) > f.MaxConflicts {
			slices.SortFunc(matches, func(a, b string) int {
				return strings.Compare(b, a)
			})
			for _, match := range matches[f.MaxConflicts:] {
				if gerr := f.mtimefs.Remove(match); gerr != nil {
					f.sl.Debug("Failed to remove extra conflict copy", slogutil.Error(gerr))
				}
			}
		}
	}
	if err == nil {
		scanChan <- newName
	}
	return err
}

func (f *sendReceiveFolder) newPullError(path string, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Error because the folder stopped - no point logging/tracking
		return
	}

	f.errorsMut.Lock()
	defer f.errorsMut.Unlock()

	// We might get more than one error report for a file (i.e. error on
	// Write() followed by Close()); we keep the first error as that is
	// probably closer to the root cause.
	if _, ok := f.tempPullErrors[path]; ok {
		return
	}

	// Establish context to differentiate from errors while scanning.
	// Use "syncing" as opposed to "pulling" as the latter might be used
	// for errors occurring specifically in the puller routine.
	errStr := fmt.Sprintf("syncing: %s", err)
	f.tempPullErrors[path] = errStr

	f.sl.Debug("New pull error", slogutil.FilePath(path), slogutil.Error(err))
}

// deleteItemOnDisk deletes the file represented by old that is about to be replaced by new.
func (f *sendReceiveFolder) deleteItemOnDisk(item protocol.FileInfo, scanChan chan<- string) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("%s: %w", contextRemovingOldItem, err)
		}
	}()

	switch {
	case item.IsDirectory():
		// Directories aren't archived and need special treatment due
		// to potential children.
		return f.deleteDirOnDisk(item.Name, scanChan)

	case !item.IsSymlink() && f.versioner != nil:
		// If we should use versioning, let the versioner archive the
		// file before we replace it. Archiving a non-existent file is not
		// an error.
		// Symlinks aren't archived.

		return f.inWritableDir(f.versioner.Archive, item.Name)
	}

	return f.inWritableDir(f.mtimefs.Remove, item.Name)
}

// deleteDirOnDisk attempts to delete a directory. It checks for files/dirs inside
// the directory and removes them if possible or returns an error if it fails
func (f *sendReceiveFolder) deleteDirOnDisk(dir string, scanChan chan<- string) error {
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(dir)); err != nil {
		if deletionPathAbsent(err) {
			return nil
		}
		return err
	}

	if err := f.deleteDirOnDiskHandleChildren(dir, scanChan); err != nil {
		// Only an actual absence of the root can resolve a failed walk.
		// Preserve policy refusals and errors reading a still-present root.
		if fs.IsNotExist(err) {
			return f.confirmRemoval(dir, err)
		}
		return err
	}

	return f.confirmRemoval(dir, f.inWritableDir(f.mtimefs.Remove, dir))
}

// A structural absence means the indexed path cannot be traversed inside
// the folder. Permission, device and arbitrary stat errors do not prove it.
func deletionPathAbsent(err error) bool {
	var notDir *osutil.NotADirectoryError
	var symlink *osutil.TraversesSymlinkError
	return fs.IsNotExist(err) || errors.As(err, &notDir) || errors.As(err, &symlink)
}

// Resolve a failed ordinary Remove only from positive evidence of absence.
// Inspect parents first: never follow a substituted symlink out of the folder.
func (f *sendReceiveFolder) confirmRemoval(name string, removeErr error) error {
	if removeErr == nil {
		return nil
	}
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(name)); err != nil {
		if deletionPathAbsent(err) {
			return nil
		}
		return errors.Join(removeErr, err)
	}
	_, err := f.mtimefs.Lstat(name)
	if fs.IsNotExist(err) || fs.IsErrCaseConflict(err) {
		return nil
	}
	return errors.Join(removeErr, err)
}

func (f *sendReceiveFolder) deleteDirOnDiskHandleChildren(dir string, scanChan chan<- string) error {
	return f.inspectDirReplacement(dir, scanChan, false)
}

// A dry run uses the same child classification but performs no filesystem
// mutations. Do not mistake a planned deletion for a completed deletion.
func (f *sendReceiveFolder) inspectDirReplacement(dir string, scanChan chan<- string, dryRun bool) error {
	var dirsToDelete []string
	var hasIgnored, hasKnown, hasToBeScanned, hasReceiveOnlyChanged bool
	var delErr error
	err := f.mtimefs.Walk(dir, func(path string, info fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if path == dir {
			return nil
		}
		switch match := f.ignores.Match(path); {
		case match.IsDeletable():
			if info.IsDir() {
				dirsToDelete = append(dirsToDelete, path)
				return nil
			}
			fallthrough
		case fs.IsTemporary(path):
			if !dryRun {
				if err := f.mtimefs.Remove(path); err != nil && delErr == nil {
					delErr = err
				}
			}
			return nil
		case match.IsIgnored():
			hasIgnored = true
			return nil
		}
		cf, ok, err := f.model.sdb.GetDeviceFile(f.folderID, protocol.LocalDeviceID, path)
		if err != nil {
			return err
		}
		switch {
		case !ok || cf.IsDeleted():
			// Something appeared in the dir that we either are not
			// aware of at all or that we think should be deleted
			// -> schedule scan.
			scanChan <- path
			hasToBeScanned = true
			return nil
		case ok && f.Type == config.FolderTypeReceiveOnly && cf.IsReceiveOnlyChanged():
			hasReceiveOnlyChanged = true
			return nil
		}
		diskFile, err := scanner.CreateFileInfo(info, path, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
		if err != nil {
			// Lets just assume the file has changed.
			scanChan <- path
			hasToBeScanned = true
			return nil //nolint:nilerr
		}
		if !cf.IsEquivalentOptional(diskFile, protocol.FileInfoComparison{
			ModTimeWindow:   f.modTimeWindow,
			IgnorePerms:     f.IgnorePerms,
			IgnoreBlocks:    true,
			IgnoreFlags:     protocol.LocalAllFlags,
			IgnoreOwnership: !f.SyncOwnership,
			IgnoreXattrs:    !f.SyncXattrs,
		}) {
			// File on disk changed compared to what we have in db
			// -> schedule scan.
			scanChan <- path
			hasToBeScanned = true
			return nil
		}
		// Dir contains file that is valid according to db and
		// not ignored -> something weird is going on
		hasKnown = true
		return nil
	})
	if err != nil {
		return err
	}

	if !dryRun {
		for i := range dirsToDelete {
			if err := f.mtimefs.Remove(dirsToDelete[len(dirsToDelete)-1-i]); err != nil && delErr == nil {
				delErr = err
			}
		}
	}

	// "Error precedence":
	// Something changed on disk, check that and maybe all else gets resolved
	if hasToBeScanned {
		return errDirHasToBeScanned
	}
	// Ignored files will never be touched, i.e. this will keep failing until
	// user acts.
	if hasIgnored {
		return errDirHasIgnored
	}
	if hasReceiveOnlyChanged {
		// Pretend we deleted the directory. It will be resurrected as a
		// receive-only changed item on scan.
		scanChan <- dir
		if dryRun {
			return errDirNotEmpty
		}
		return nil
	}
	if hasKnown {
		return errDirNotEmpty
	}
	// All good, except maybe failing to remove a (?d) ignored item
	return delErr
}

// scanIfItemChanged schedules the given file for scanning and returns errModified
// if it differs from the information in the database. Returns nil if the file has
// not changed.
func (f *sendReceiveFolder) scanIfItemChanged(name string, stat fs.FileInfo, item protocol.FileInfo, hasItem bool, fromDelete bool, scanChan chan<- string) (err error) {
	defer func() {
		if errors.Is(err, errModified) {
			scanChan <- name
		}
	}()

	if !hasItem || item.Deleted {
		// The item appeared from nowhere
		return errModified
	}

	// Check that the item on disk is what we expect it to be according
	// to the database. If there's a mismatch here, there might be local
	// changes that we don't know about yet and we should scan before
	// touching the item.
	statItem, err := scanner.CreateFileInfo(stat, item.Name, f.mtimefs, f.SyncOwnership, f.SyncXattrs, f.XattrFilter)
	if err != nil {
		return fmt.Errorf("comparing item on disk to db: %w", err)
	}
	if !statItem.IsEquivalentOptional(item, protocol.FileInfoComparison{
		ModTimeWindow:   f.modTimeWindow,
		IgnorePerms:     f.IgnorePerms,
		IgnoreBlocks:    true,
		IgnoreFlags:     protocol.LocalAllFlags,
		IgnoreOwnership: fromDelete || !f.SyncOwnership,
		IgnoreXattrs:    fromDelete || !f.SyncXattrs,
	}) {
		return errModified
	}

	return nil
}

// checkToBeDeleted makes sure the file on disk is compatible with what there is
// in the DB before the caller proceeds with actually deleting it.
// I.e. non-nil error status means "Do not delete!" or "is already deleted".
func (f *sendReceiveFolder) checkToBeDeleted(file, cur protocol.FileInfo, hasCur bool, scanChan chan<- string) error {
	if err := osutil.TraversesSymlink(f.mtimefs, filepath.Dir(file.Name)); err != nil {
		if deletionPathAbsent(err) {
			f.sl.Debug("Not deleting item behind non-directory parent, but updating database", slogutil.FilePath(file.Name))
			return fs.ErrNotExist
		}
		return err
	}

	stat, err := f.mtimefs.Lstat(file.Name)
	deleted := fs.IsNotExist(err) || fs.IsErrCaseConflict(err)
	if !deleted && err != nil {
		return err
	}
	if deleted {
		if hasCur && !cur.Deleted && !cur.IsUnsupported() {
			scanChan <- file.Name
			return errModified
		}
		f.sl.Debug("Not deleting item we don't have, but updating database", slogutil.FilePath(file.Name))
		return err
	}

	return f.scanIfItemChanged(file.Name, stat, cur, hasCur, true, scanChan)
}

// setPlatformData makes adjustments to the metadata that should happen for
// all types (files, directories, symlinks). This should be one of the last
// things we do to a file when syncing changes to it.
func (f *sendReceiveFolder) setPlatformData(file *protocol.FileInfo, name string) error {
	if f.SyncXattrs {
		// Set extended attributes.
		if err := f.mtimefs.SetXattr(name, file.Platform.Xattrs(), f.XattrFilter); errors.Is(err, fs.ErrXattrsNotSupported) {
			f.sl.Debug("Cannot set xattrs (not supported)", slogutil.FilePath(file.Name), slogutil.Error(err))
		} else if err != nil {
			return err
		}
	}

	if f.SyncOwnership {
		// Set ownership based on file metadata.
		if err := f.syncOwnership(file, name); err != nil {
			return err
		}
	} else if f.CopyOwnershipFromParent {
		// Copy the parent owner and group.
		if err := f.copyOwnershipFromParent(name); err != nil {
			return err
		}
	}

	return nil
}

func (f *sendReceiveFolder) copyOwnershipFromParent(path string) error {
	if build.IsWindows {
		// Can't do anything.
		return nil
	}

	info, err := f.mtimefs.Lstat(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("copy owner from parent: %w", err)
	}
	if err := f.mtimefs.Lchown(path, strconv.Itoa(info.Owner()), strconv.Itoa(info.Group())); err != nil {
		return fmt.Errorf("copy owner from parent: %w", err)
	}
	return nil
}

func (f *sendReceiveFolder) inWritableDir(fn func(string) error, path string) error {
	return inWritableDir(fn, f.mtimefs, path, f.IgnorePerms)
}

func (f *sendReceiveFolder) limitedWriteAt(ctx context.Context, fd io.WriterAt, data []byte, offset int64) error {
	return f.withLimiter(ctx, func() error {
		return writeExactAt(fd, data, offset)
	})
}

func (f *sendReceiveFolder) withLimiter(ctx context.Context, fn func() error) error {
	if err := f.writeLimiter.TakeWithContext(ctx, 1); err != nil {
		return err
	}
	defer f.writeLimiter.Give(1)
	return fn()
}

// A []FileError is sent as part of an event and will be JSON serialized.
type FileError struct {
	Path string `json:"path"`
	Err  string `json:"error"`
}

func conflictName(name, lastModBy string) string {
	ext := filepath.Ext(name)
	return name[:len(name)-len(ext)] + time.Now().Format(".sync-conflict-20060102-150405-") + lastModBy + ext
}

func isConflict(name string) bool {
	return strings.Contains(filepath.Base(name), ".sync-conflict-")
}

func existingConflicts(name string, fs fs.Filesystem) []string {
	ext := filepath.Ext(name)
	matches, err := fsutil.Glob(fs, name[:len(name)-len(ext)]+".sync-conflict-????????-??????*"+ext)
	if err != nil {
		slog.Debug("Globbing for conflicts failed", slogutil.Error(err))
	}
	return matches
}
