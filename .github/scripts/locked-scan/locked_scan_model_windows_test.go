//go:build windows

package model

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/sys/windows"
)

func lockedScanCount(t *testing.T, id string) float64 {
	t.Helper()
	var metric dto.Metric
	if err := metricFolderScans.WithLabelValues(id).Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetCounter().GetValue()
}

func lockedScanWait(t *testing.T, limit time.Duration, why string, f func() bool) {
	t.Helper()
	until := time.Now().Add(limit)
	for {
		if f() {
			return
		}
		if time.Now().After(until) {
			t.Fatalf("timeout: %s", why)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func lockedScanMatches(fi protocol.FileInfo, want []byte) bool {
	if fi.Deleted || fi.IsInvalid() || fi.Size != int64(len(want)) || len(fi.Blocks) == 0 {
		return false
	}
	var off int64
	for _, b := range fi.Blocks {
		end := off + int64(b.Size)
		if b.Offset != off || b.Size <= 0 || end > int64(len(want)) {
			return false
		}
		h := sha256.Sum256(want[off:end])
		if !bytes.Equal(b.Hash, h[:]) {
			return false
		}
		off = end
	}
	return off == int64(len(want))
}

func TestRC6LockedScanRetryWindows(t *testing.T) {
	for _, tc := range []struct{ full, indexed, nonNFC bool }{
		{false, false, false}, {false, true, false}, {true, false, false}, {true, true, false}, {true, false, true},
	} {
		full, indexed, nonNFC := tc.full, tc.indexed, tc.nonNFC
		t.Run(fmt.Sprintf("full=%t/indexed=%t/nfd=%t", full, indexed, nonNFC), func(t *testing.T) {
			w, fcfg := newDefaultCfgWrapper(t)
			fcfg.ID = fmt.Sprintf("locked-scan-%t-%t-%t", full, indexed, nonNFC)
			fcfg.FilesystemType = config.FilesystemTypeBasic
			fcfg.Path = t.TempDir()
			fcfg.Type = config.FolderTypeSendOnly
			fcfg.FSWatcherEnabled = false
			fcfg.RescanIntervalS = 0
			fcfg.CaseSensitiveFS = false
			fcfg.JunctionsAsDirs = false
			fcfg.AutoNormalize = true
			fcfg.MarkerName = config.DefaultMarkerName
			must(t, fcfg.CreateMarker())
			waiter, err := w.Modify(func(c *config.Configuration) { c.Folders = []config.FolderConfiguration{fcfg} })
			must(t, err)
			waiter.Wait()
			dir, id := fcfg.Path, fcfg.ID
			name, rawName := "locked.TIB", "locked.TIB"
			if nonNFC {
				name, rawName = "é.TIB", "e\u0301.TIB"
			}
			const neighbor = "neighbor.bin"
			path := filepath.Join(dir, rawName)
			next := bytes.Repeat([]byte{1, 2, 3, 4}, 100000)
			prior := []byte("previous complete file")
			neighborData := []byte("changed neighbor while TIB was locked")
			must(t, os.WriteFile(filepath.Join(dir, neighbor), []byte("old neighbor"), 0600))
			if indexed {
				must(t, os.WriteFile(path, prior, 0600))
			}
			m := setupModel(t, w)
			defer cleanupModel(m)
			old, hadOld := m.testCurrentFolderFile(id, name)
			if indexed != hadOld || indexed && !lockedScanMatches(old, prior) {
				t.Fatalf("invalid initial index: %v %v", hadOld, old)
			}
			evs := m.evLogger.Subscribe(events.Failure | events.LocalIndexUpdated)
			defer evs.Unsubscribe()
			p, err := windows.UTF16PtrFromString(path)
			must(t, err)
			h, err := windows.CreateFile(p, windows.GENERIC_WRITE, 0, nil, windows.CREATE_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL, 0)
			must(t, err)
			locked := os.NewFile(uintptr(h), path)
			defer locked.Close()
			write := func(p []byte) {
				t.Helper()
				n, e := locked.Write(p)
				must(t, e)
				if n != len(p) {
					t.Fatal("short write")
				}
				must(t, locked.Sync())
			}
			write(next[:len(next)/2])
			_, err = fcfg.Filesystem().Lstat(rawName)
			if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
				t.Fatalf("expected genuine ERROR_SHARING_VIOLATION, got %v", err)
			}
			t.Logf("Reproduced native lock: %v", err)
			must(t, os.WriteFile(filepath.Join(dir, neighbor), neighborData, 0600))
			if full {
				must(t, m.ScanFolder(id))
			} else {
				must(t, m.ScanFolderSubdirs(id, []string{name, neighbor}))
			}
			isIdle := func() bool {
				s, _, e := m.State(id)
				return e == nil && s == "idle"
			}
			hasError := func() bool {
				es, e := m.FolderErrors(id)
				must(t, e)
				for _, fe := range es {
					if fe.Path == rawName || nonNFC && fe.Path == "." {
						return true
					}
				}
				return false
			}
			assertHeld := func() {
				t.Helper()
				got, ok := m.testCurrentFolderFile(id, name)
				if indexed {
					if !ok || got.Deleted || !got.Version.Equal(old.Version) || got.Sequence != old.Sequence || !lockedScanMatches(got, prior) {
						t.Fatalf("existing index changed while locked: %v %v", ok, got)
					}
				} else if ok {
					t.Fatalf("new partial file indexed: %v", got)
				}
				if nonNFC {
					if rawEntry, ok := m.testCurrentFolderFile(id, rawName); ok && !rawEntry.Deleted {
						t.Fatalf("new partial NFD file indexed: %v", rawEntry)
					}
				}
				n, ok := m.testCurrentFolderFile(id, neighbor)
				if !ok || !lockedScanMatches(n, neighborData) {
					t.Fatalf("neighbor not indexed: %v %v", ok, n)
				}
			}
			assertHeld()
			if !hasError() {
				t.Fatal("missing folder error after locked scan")
			}
			first := lockedScanCount(t, id)
			lockedScanWait(t, 45*time.Second, "automatic retry while lock held", func() bool {
				return lockedScanCount(t, id) > first && isIdle() && hasError()
			})
			assertHeld()
			t.Log("automatic retry observed; held file not added/changed/deleted")
			// Reject any public index notification for this path while held,
			// and global walk failures. Explicit DB checks above establish index data.
			readEvents := func(held bool) {
				for {
					select {
					case ev := <-evs.C():
						if ev.Type == events.Failure && strings.Contains(fmt.Sprint(ev.Data), "Unexpected error while walking") {
							t.Fatalf("global scanner failure: %v", ev.Data)
						}
						if held && ev.Type == events.LocalIndexUpdated {
							if d, ok := ev.Data.(map[string]any); ok {
								if names, ok := d["filenames"].([]string); ok {
									for _, n := range names {
										if n == name || n == rawName {
											t.Fatal("held file index notification")
										}
									}
								}
							}
						}
					case <-time.After(100 * time.Millisecond):
						return
					}
				}
			}
			readEvents(true)
			write(next[len(next)/2:])
			must(t, locked.Close())
			lockedScanWait(t, 90*time.Second, "automatic retry after unlock", func() bool {
				got, ok := m.testCurrentFolderFile(id, name)
				return ok && lockedScanMatches(got, next) && isIdle() && !hasError()
			})
			t.Log("unlocked complete file automatically indexed with exact SHA-256 blocks and no folder error")
			readEvents(false)
			if !full && indexed {
				must(t, os.Remove(path))
				must(t, m.ScanFolderSubdirs(id, []string{name}))
				got, ok := m.testCurrentFolderFile(id, name)
				if !ok || !got.Deleted {
					t.Fatal("normal deletion control failed")
				}
			}
		})
	}
}
