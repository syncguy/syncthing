//go:build windows

package model

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/sys/windows"
)

// Match the canonical database key for every equivalent spelling, including
// a normalized parent with an as-yet non-normalized basename.
func combinedNFDIndexEvents(t *testing.T, sub events.Subscription, id, name, unrelated string) (target, other bool) {
	t.Helper()
	name = osutil.NormalizedFilename(name)
	unrelated = osutil.NormalizedFilename(unrelated)
	for {
		select {
		case ev, ok := <-sub.C():
			if !ok {
				t.Fatal("event subscription unexpectedly closed")
			}
			if ev.Type == events.Failure && strings.Contains(fmt.Sprint(ev.Data), "Unexpected error while walking") {
				t.Fatalf("unexpected global scanner failure: %v", ev.Data)
			}
			if ev.Type != events.LocalIndexUpdated {
				continue
			}
			d, ok := ev.Data.(map[string]any)
			if !ok {
				t.Fatalf("unexpected index event data: %#v", ev.Data)
			}
			folder, ok := d["folder"].(string)
			if !ok {
				t.Fatalf("index event missing folder: %#v", d)
			}
			if folder != id {
				continue
			}
			names, ok := d["filenames"].([]string)
			if !ok {
				t.Fatalf("index event missing filenames: %#v", d)
			}
			for _, n := range names {
				switch osutil.NormalizedFilename(n) {
				case name:
					target = true
				case unrelated:
					other = true
				}
			}
		case <-time.After(100 * time.Millisecond):
			return target, other
		}
	}
}

func combinedNFDUnchanged(fi protocol.FileInfo, ok bool, old protocol.FileInfo, data []byte) bool {
	return ok && !fi.Deleted && fi.Version.Equal(old.Version) &&
		fi.Sequence == old.Sequence && lockedScanMatches(fi, data) &&
		reflect.DeepEqual(fi.Blocks, old.Blocks) && bytes.Equal(fi.BlocksHash, old.BlocksHash)
}

func TestRC6NFDCombinedRecoveryWindows(t *testing.T) {
	mode := os.Getenv("ST_LOCKED_SCAN_COMBINED_EXPECT")
	if mode != "baseline" && mode != "fixed" {
		t.Fatalf("invalid ST_LOCKED_SCAN_COMBINED_EXPECT %q", mode)
	}
	w, fcfg := prepareNFDModel(t, "locked-nfd-combined")
	dir, id := fcfg.Path, fcfg.ID
	const nfcDir = "\u00e9dir"
	const rawDir = "e\u0301dir"
	const nfcFile = "\u00e9.TIB"
	const rawFile = "e\u0301.TIB"
	const unrelated = "unrelated-delete.bin"
	name := filepath.Join(nfcDir, nfcFile)
	rawName := filepath.Join(rawDir, rawFile)
	intermediate := filepath.Join(nfcDir, rawFile)
	nfcPath := filepath.Join(dir, name)
	rawPath := filepath.Join(dir, rawName)
	intermediatePath := filepath.Join(dir, intermediate)
	nfcDirPath := filepath.Join(dir, nfcDir)
	rawDirPath := filepath.Join(dir, rawDir)
	unrelatedPath := filepath.Join(dir, unrelated)

	data := bytes.Repeat([]byte{9, 8, 7, 6}, 100000)
	otherData := []byte("unrelated initially indexed file, later really removed")
	must(t, os.Mkdir(nfcDirPath, 0700))
	must(t, os.WriteFile(nfcPath, data, 0600))
	must(t, os.WriteFile(unrelatedPath, otherData, 0600))
	m := setupModel(t, w)
	defer cleanupModel(m)
	lockedScanWait(t, 5*time.Second, "initial scan idle", func() bool {
		return nfdScanIdle(m, id)
	})
	old, ok := m.testCurrentFolderFile(id, name)
	if !ok || !lockedScanMatches(old, data) {
		t.Fatalf("invalid initial indexed NFC child: %v %v", ok, old)
	}
	oldOther, ok := m.testCurrentFolderFile(id, unrelated)
	if !ok || !lockedScanMatches(oldOther, otherData) {
		t.Fatalf("invalid initial unrelated file: %v %v", ok, oldOther)
	}
	sub := m.evLogger.Subscribe(events.Failure | events.LocalIndexUpdated)
	defer sub.Unsubscribe()

	// Change both spellings outside Syncthing; do not change the contents.
	must(t, os.Rename(nfcPath, intermediatePath))
	nfdScanMissing(t, nfcPath)
	must(t, os.Rename(nfcDirPath, rawDirPath))
	nfdScanMissing(t, nfcDirPath)
	rawData, err := os.ReadFile(rawPath)
	must(t, err)
	if !bytes.Equal(rawData, data) {
		t.Fatal("NFD rename changed disk content")
	}

	// Require a genuine exclusive Win32 handle and actual metadata code 32.
	// No artificial callback fallback in this address-specific regression.
	p, err := windows.UTF16PtrFromString(rawDirPath)
	must(t, err)
	h, err := windows.CreateFile(p, windows.GENERIC_READ, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	must(t, err)
	closed := false
	defer func() {
		if !closed {
			_ = windows.CloseHandle(h)
		}
	}()
	_, err = fcfg.Filesystem().Lstat(rawDir)
	if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		t.Fatalf("expected genuine ERROR_SHARING_VIOLATION on NFD directory, got %v", err)
	}
	t.Logf("Native NFD directory 32: %v", err)

	// First manual full scan: child not traversed, prior generation retained.
	before := lockedScanCount(t, id)
	must(t, m.ScanFolder(id))
	lockedScanWait(t, 5*time.Second, "locked scan idle", func() bool {
		return lockedScanCount(t, id) > before && nfdScanIdle(m, id)
	})
	if !nfdScanFolderError(t, m, id, ".") {
		t.Fatal("missing aggregate retry after real NFD directory lock")
	}
	got, ok := m.testCurrentFolderFile(id, name)
	if !combinedNFDUnchanged(got, ok, old, data) {
		t.Fatalf("first locked scan changed prior generation: old=%v got=%v ok=%v", old, got, ok)
	}
	if targetEvent, otherEvent := combinedNFDIndexEvents(t, sub, id, name, unrelated); targetEvent || otherEvent {
		t.Fatalf("index notification for unchanged file while directory locked: target=%v unrelated=%v", targetEvent, otherEvent)
	}
	first := lockedScanCount(t, id)
	// The unrelated deletion must happen in the problematic automatic pass,
	// not in the already-protected initial locked pass.
	must(t, os.Remove(unrelatedPath))
	nfdScanMissing(t, unrelatedPath)
	must(t, windows.CloseHandle(h))
	closed = true

	// First automatic scan renames only the parent: the walk cannot visit
	// its old descendants until a later pass. Capture that exact generation,
	// not just the eventual successful state.
	lockedScanWait(t, 45*time.Second, "first automatic directory normalization (not later file scan)", func() bool {
		_, e := os.Lstat(nfcDirPath)
		return lockedScanCount(t, id) == first+1 && nfdScanIdle(m, id) && e == nil
	})
	nfdScanMissing(t, rawDirPath)
	nfdScanMissing(t, nfcPath)
	intermediateData, err := os.ReadFile(intermediatePath)
	must(t, err)
	if !bytes.Equal(intermediateData, data) {
		t.Fatal("intermediate NFD child absent or changed")
	}
	// Require the still-pending aggregate and exactly one automatic scan even
	// when observing the false deletion; this excludes final-state-only tests.
	if !nfdScanFolderError(t, m, id, ".") || lockedScanCount(t, id) != first+1 {
		t.Fatal("wrong intermediate phase: aggregate cleared or another scan ran")
	}
	got, ok = m.testCurrentFolderFile(id, name)
	gone, goneOK := m.testCurrentFolderFile(id, unrelated)
	targetEvent, otherEvent := combinedNFDIndexEvents(t, sub, id, name, unrelated)
	if !goneOK || !gone.Deleted || gone.Sequence <= oldOther.Sequence || gone.Version.Equal(oldOther.Version) || len(gone.Blocks) != 0 || !otherEvent {
		t.Fatalf("unrelated actual deletion not committed/notified in first automatic scan: old=%v got=%v ok=%v event=%v", oldOther, gone, goneOK, otherEvent)
	}
	if mode == "baseline" {
		if !ok || !got.Deleted || got.Sequence <= old.Sequence || got.Version.Equal(old.Version) || len(got.Blocks) != 0 || len(got.BlocksHash) != 0 || !targetEvent {
			t.Fatalf("BASELINE HYPOTHESIS NOT REPRODUCED: expected false tombstone while NFD child physically exists; old=%v got=%v ok=%v event=%v", old, got, ok, targetEvent)
		}
		t.Logf("BASELINE OBSERVED combined NFD false tombstone (not product PASS): old sequence=%d deleted sequence=%d; version changed, blocks cleared, index event present, NFD file still on disk; unrelated deletion valid", old.Sequence, got.Sequence)
		return
	}
	if !combinedNFDUnchanged(got, ok, old, data) || targetEvent {
		t.Fatalf("candidate lost prior indexed child before descendant visit: old=%v got=%v ok=%v event=%v", old, got, ok, targetEvent)
	}
	t.Logf("FIXED intermediate combined NFD: child still NFD, old version/sequence=%d/blocks preserved; no child index event; unrelated deletion committed/notified", old.Sequence)

	// No further explicit scan. The aggregate retry must normalize the
	// basename and prove the unchanged TIB's entire block list.
	lockedScanWait(t, 90*time.Second, "second automatic full scan normalizing the child", func() bool {
		f, exists := m.testCurrentFolderFile(id, name)
		_, e := os.Lstat(nfcPath)
		return lockedScanCount(t, id) > first+1 && nfdScanIdle(m, id) &&
			e == nil && exists && lockedScanMatches(f, data) && !nfdScanFolderError(t, m, id, ".")
	})
	nfdScanMissing(t, intermediatePath)
	finalData, err := os.ReadFile(nfcPath)
	must(t, err)
	got, ok = m.testCurrentFolderFile(id, name)
	if !bytes.Equal(finalData, data) || !ok || !lockedScanMatches(got, data) ||
		!reflect.DeepEqual(got.Blocks, old.Blocks) || !bytes.Equal(got.BlocksHash, old.BlocksHash) {
		t.Fatalf("final normalized child contents/index mismatch: old=%v got=%v ok=%v", old, got, ok)
	}
	gone, goneOK = m.testCurrentFolderFile(id, unrelated)
	if !goneOK || !gone.Deleted {
		t.Fatal("unrelated deletion reverted")
	}
	combinedNFDIndexEvents(t, sub, id, name, unrelated) // legitimate final metadata update may be emitted
	t.Log("FIXED combined NFD recovery: automatic child normalization, original SHA-256 blocks, unrelated deletion preserved")
}
