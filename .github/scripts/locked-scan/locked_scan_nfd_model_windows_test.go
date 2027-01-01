//go:build windows

package model

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/fs"
	"golang.org/x/sys/windows"
)

func prepareNFDModel(t *testing.T, id string) (config.Wrapper, config.FolderConfiguration) {
	t.Helper()
	w, fcfg := newDefaultCfgWrapper(t)
	fcfg.ID = id
	fcfg.FilesystemType = config.FilesystemTypeBasic
	fcfg.Path = t.TempDir()
	fcfg.Type = config.FolderTypeSendOnly
	fcfg.FSWatcherEnabled = false
	fcfg.RescanIntervalS = 0
	fcfg.CaseSensitiveFS = false
	fcfg.JunctionsAsDirs = false
	fcfg.AutoNormalize = true
	fcfg.ScanProgressIntervalS = -1
	fcfg.MarkerName = config.DefaultMarkerName
	must(t, fcfg.CreateMarker())
	waiter, err := w.Modify(func(c *config.Configuration) { c.Folders = []config.FolderConfiguration{fcfg} })
	must(t, err)
	waiter.Wait()
	return w, fcfg
}
func nfdScanIdle(m *testModel, id string) bool {
	s, _, err := m.State(id)
	return err == nil && s == "idle"
}
func nfdScanFolderError(t *testing.T, m *testModel, id, path string) bool {
	t.Helper()
	es, e := m.FolderErrors(id)
	must(t, e)
	for _, fe := range es {
		if fe.Path == path { return true }
	}
	return false
}
func nfdScanMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("expected physical absence %q, got %v", path, err)
	}
}
func nfdScanEvents(t *testing.T, sub events.Subscription, name, raw string) (updated bool) {
	t.Helper()
	for {
		select {
		case ev, ok := <-sub.C():
			if !ok { t.Fatal("event subscription unexpectedly closed") }
			if ev.Type == events.Failure && strings.Contains(fmt.Sprint(ev.Data), "Unexpected error while walking") { t.Fatalf("unexpected global scanner failure: %v", ev.Data) }
			if ev.Type == events.LocalIndexUpdated {
				if d, ok := ev.Data.(map[string]any); ok {
					if names, ok := d["filenames"].([]string); ok {
						for _, n := range names {
							if n == name || n == raw { updated = true }
						}
					}
				}
			}
		case <-time.After(100*time.Millisecond):
			return updated
		}
	}
}
func TestRC6NFDRecoveryWindows(t *testing.T) {
	mode := os.Getenv("ST_LOCKED_SCAN_NFD_EXPECT")
	if mode != "baseline" && mode != "fixed" { t.Fatalf("invalid ST_LOCKED_SCAN_NFD_EXPECT %q", mode) }
	baseline := mode == "baseline"
	for _, full := range []bool{false,true} {
		t.Run(fmt.Sprintf("indexed-file/full=%t", full), func(t *testing.T) { testIndexedNFDLockedFile(t, full, baseline) })
	}
	t.Run("normalized-directory", func(t *testing.T) { testNFDLockedDirectory(t, baseline) })
}
func testIndexedNFDLockedFile(t *testing.T, full, baseline bool) {
	w, fcfg := prepareNFDModel(t, fmt.Sprintf("locked-nfd-indexed-%t", full))
	const name = "\u00e9.TIB"
	const rawName = "e\u0301.TIB"
	const clone = "0clone.TIB"
	const neighbor = "neighbor.bin"
	dir, id := fcfg.Path, fcfg.ID
	path, rawPath := filepath.Join(dir, name), filepath.Join(dir, rawName)
	prior := []byte("previous complete file")
	next := bytes.Repeat([]byte{1,2,3,4}, 100000)
	neighborData := []byte("changed neighbor while TIB was locked")
	must(t, os.WriteFile(path, prior, 0600))
	must(t, os.WriteFile(filepath.Join(dir, neighbor), []byte("old neighbor"), 0600))
	m := setupModel(t, w)
	defer cleanupModel(m)
	old, ok := m.testCurrentFolderFile(id, name)
	if !ok || !lockedScanMatches(old, prior) { t.Fatalf("invalid initial NFC index: %v %v", ok, old) }
	sub := m.evLogger.Subscribe(events.Failure|events.LocalIndexUpdated)
	defer sub.Unsubscribe()
	must(t, os.Rename(path, rawPath))
	nfdScanMissing(t, path)
	p, err := windows.UTF16PtrFromString(rawPath)
	must(t, err)
	h, err := windows.CreateFile(p, windows.GENERIC_WRITE,0,nil,windows.CREATE_ALWAYS,windows.FILE_ATTRIBUTE_NORMAL,0)
	must(t, err)
	locked := os.NewFile(uintptr(h), rawPath)
	defer locked.Close()
	write := func(p []byte) {
		t.Helper()
		n,e := locked.Write(p)
		must(t,e)
		if n != len(p) { t.Fatal("short write") }
		must(t,locked.Sync())
	}
	write(next[:len(next)/2])
	_, err = fcfg.Filesystem().Lstat(rawName)
	if !errors.Is(err, windows.ERROR_SHARING_VIOLATION) { t.Fatalf("expected real 32 for raw NFD file, got %v", err) }
	t.Logf("native NFD 32: %v", err)
	// Identical new clone sorted before NFD + progress off permits streaming
	// hash result to arrive before sharing error, exercising findRename too.
	must(t, os.WriteFile(filepath.Join(dir, clone), prior, 0600))
	must(t, os.WriteFile(filepath.Join(dir, neighbor), neighborData, 0600))
	if full { must(t, m.ScanFolder(id)) } else { must(t, m.ScanFolderSubdirs(id, []string{rawName, clone, neighbor})) }
	if !nfdScanFolderError(t, m, id, ".") { t.Fatal("missing aggregate retry after NFD lock") }
	checkOther := func() {
		t.Helper()
		for _, v := range []struct { path string; data []byte }{{clone,prior},{neighbor,neighborData}} {
			fi,ok := m.testCurrentFolderFile(id, v.path)
			if !ok || !lockedScanMatches(fi,v.data) { t.Fatalf("unrelated file not indexed: %s %v %v",v.path,ok,fi) }
		}
	}
	checkOther()
	got,ok := m.testCurrentFolderFile(id,name)
	if baseline {
		if !ok || !got.Deleted || got.Sequence <= old.Sequence { t.Fatalf("baseline false deletion NOT observed: ok=%v old=%v got=%v",ok,old,got) }
		if !nfdScanEvents(t,sub,name,rawName) { t.Fatal("baseline false deletion lacks index notification") }
		t.Logf("BASELINE OBSERVED false deletion: old sequence=%d deleted sequence=%d",old.Sequence,got.Sequence)
		return
	}
	assertHeld := func() {
		t.Helper()
		fi,ok := m.testCurrentFolderFile(id,name)
		if !ok || fi.Deleted || !fi.Version.Equal(old.Version) || fi.Sequence != old.Sequence || !lockedScanMatches(fi,prior) { t.Fatalf("prior NFC index changed while NFD locked: %v %v",ok,fi) }
		checkOther()
	}
	assertHeld()
	first := lockedScanCount(t,id)
	lockedScanWait(t,45*time.Second,"automatic retry while NFD file locked",func()bool {
		return lockedScanCount(t,id)>first && nfdScanIdle(m,id) && nfdScanFolderError(t,m,id,".")
	})
	assertHeld()
	if nfdScanEvents(t,sub,name,rawName) { t.Fatal("held NFD/NFC index notification") }
	write(next[len(next)/2:])
	must(t,locked.Close())
	lockedScanWait(t,90*time.Second,"automatic indexed NFD recovery",func()bool {
		fi,ok := m.testCurrentFolderFile(id,name)
		return ok && lockedScanMatches(fi,next) && nfdScanIdle(m,id) && !nfdScanFolderError(t,m,id,".") && !nfdScanFolderError(t,m,id,rawName)
	})
	nfdScanMissing(t,rawPath)
	data,err := os.ReadFile(path)
	must(t,err)
	if !bytes.Equal(data,next) { t.Fatal("normalized file disk bytes differ") }
	nfdScanEvents(t,sub,name,rawName)
	checkOther()
	must(t,os.Remove(path))
	must(t,m.ScanFolderSubdirs(id,[]string{name}))
	gone,ok := m.testCurrentFolderFile(id,name)
	if !ok || !gone.Deleted { t.Fatal("genuine deletion was not indexed") }
	t.Log("FIXED preserved previously indexed NFC, external clone and neighbor; normalized full content and genuine deletion")
}

// If the runner permits metadata access despite a native no-share directory
// handle, inject the callback that a failed walker Lstat would produce, and
// prevent descent of the real dir. Explicitly simulated, never native evidence.
type nfdDirFaultFS struct { fs.Filesystem; path string; blocked atomic.Bool }
func (f *nfdDirFaultFS) Walk(root string,fn fs.WalkFunc) error {
	return f.Filesystem.Walk(root,func(path string,info fs.FileInfo,err error)error {
		if f.blocked.Load() && path==f.path && err==nil && info!=nil && info.IsDir() {
			if e:=fn(path,nil,&os.PathError{Op:"statat",Path:path,Err:windows.ERROR_SHARING_VIOLATION});e!=nil { return e }
			return fs.SkipDir
		}
		return fn(path,info,err)
	})
}
func testNFDLockedDirectory(t *testing.T,baseline bool) {
	w,fcfg := prepareNFDModel(t,"locked-nfd-dir")
	m := setupModel(t,w)
	defer cleanupModel(m)
	dir,id := fcfg.Path,fcfg.ID
	const rawDir = "e\u0301dir"
	const nfcDir = "\u00e9dir"
	const child = "data.TIB"
	rawPath,nfcPath := filepath.Join(dir,rawDir),filepath.Join(dir,nfcDir)
	childName := filepath.Join(nfcDir,child)
	want := bytes.Repeat([]byte{9,8,7,6},100000)
	must(t,os.Mkdir(rawPath,0700))
	must(t,os.WriteFile(filepath.Join(rawPath,child),want,0600))
	nfdScanMissing(t,nfcPath)
	p,err := windows.UTF16PtrFromString(rawPath)
	must(t,err)
	h,nativeErr := windows.CreateFile(p,windows.GENERIC_READ,0,nil,windows.OPEN_EXISTING,windows.FILE_FLAG_BACKUP_SEMANTICS,0)
	var fault *nfdDirFaultFS
	if nativeErr != nil { h=windows.InvalidHandle } else {
		_,nativeErr=fcfg.Filesystem().Lstat(rawDir)
		if !errors.Is(nativeErr,windows.ERROR_SHARING_VIOLATION) { must(t,windows.CloseHandle(h)); h=windows.InvalidHandle }
	}
	if h==windows.InvalidHandle || !errors.Is(nativeErr,windows.ERROR_SHARING_VIOLATION) {
		t.Logf("directory native metadata lock unavailable (%v); injecting code 32 in Walk Lstat callback",nativeErr)
		h=windows.InvalidHandle
		m.mut.RLock()
		r,ok:=m.folderRunners.Get(id)
		m.mut.RUnlock()
		if !ok {t.Fatal("missing running folder")}
		runner,ok:=r.(*sendOnlyFolder)
		if !ok {t.Fatalf("unexpected runner type %T",r)}
		must(t,runner.doInSync(func(context.Context)error{
			fault=&nfdDirFaultFS{Filesystem:runner.mtimefs,path:rawDir}
			fault.blocked.Store(true)
			runner.mtimefs=fault
			return nil
		}))
	} else { t.Logf("native directory 32: %v",nativeErr) }
	release:=func(){
		if h!=windows.InvalidHandle { must(t,windows.CloseHandle(h)); h=windows.InvalidHandle }
		if fault!=nil {fault.blocked.Store(false)}
	}
	defer release()
	must(t,m.ScanFolder(id))
	if !nfdScanFolderError(t,m,id,".") {t.Fatal("missing aggregate directory retry")}
	if fi,ok:=m.testCurrentFolderFile(id,childName);ok&&!fi.Deleted {t.Fatalf("child visited before lock release: %v",fi)}
	first:=lockedScanCount(t,id)
	release()
	lockedScanWait(t,45*time.Second,"first automatic directory normalization",func()bool {
		_,e:=os.Lstat(nfcPath)
		return lockedScanCount(t,id)>first&&nfdScanIdle(m,id)&&e==nil
	})
	nfdScanMissing(t,rawPath)
	fi,ok:=m.testCurrentFolderFile(id,childName)
	if baseline {
		if ok&&!fi.Deleted {t.Fatalf("baseline missing child defect NOT observed: %v",fi)}
		if nfdScanFolderError(t,m,id,".") {t.Fatal("baseline aggregate did not clear, defect not observed")}
		t.Log("BASELINE OBSERVED premature aggregate completion: renamed directory, child absent from index")
		return
	}
	if (!ok||!lockedScanMatches(fi,want))&&!nfdScanFolderError(t,m,id,".") {t.Fatal("aggregate cleared before child indexed")}
	lockedScanWait(t,90*time.Second,"automatic child indexing after directory normalization",func()bool {
		got,ok:=m.testCurrentFolderFile(id,childName)
		return ok&&lockedScanMatches(got,want)&&nfdScanIdle(m,id)&&!nfdScanFolderError(t,m,id,".")
	})
	data,e:=os.ReadFile(filepath.Join(nfcPath,child))
	must(t,e)
	if !bytes.Equal(data,want){t.Fatal("normalized child bytes differ")}
	t.Log("FIXED renamed NFD directory and automatically indexed child with exact SHA-256")
}
