# RC5 native Windows two-volume investigation. All data is disposable.
$ErrorActionPreference = 'Stop'
$expected = '835750b0439779ca9b002b9dfc00dd15b9cdf5cc'
# Pin the exact integrated RC5 candidate product and test tree.
git diff --quiet $expected HEAD -- lib cmd internal gui
if ($LASTEXITCODE -ne 0) { throw 'Working product differs from the pinned integrated RC5 candidate' }
if ((git rev-parse HEAD).Trim() -ne $env:GITHUB_SHA) { throw 'Unexpected source revision' }
$volC = Get-Volume -DriveLetter C
$volD = Get-Volume -DriveLetter D
if ($volC.FileSystem -ne 'NTFS' -or $volD.FileSystem -ne 'NTFS' -or $volC.UniqueId -eq $volD.UniqueId -or -not $volC.UniqueId -or -not $volD.UniqueId) { throw 'Two distinct native NTFS volumes required' }
Write-Host "C: $($volC.FileSystem), D: $($volD.FileSystem); distinct volume identities confirmed"
$partitions = @(Get-Partition -DriveLetter C,D)
$partitions | Select-Object DriveLetter,DiskNumber,PartitionNumber | Format-Table -AutoSize
if ($partitions.Count -ne 2 -or @($partitions.DiskNumber | Sort-Object -Unique).Count -ne 2) { throw 'Expected two distinct Windows disk numbers' }
if ($volC.SizeRemaining -lt 128MB -or $volD.SizeRemaining -lt 128MB) { throw 'Insufficient disposable test space' }
$token = [guid]::NewGuid().ToString('N')
$src = "C:\rc5-native-$token"
$dst = "D:\rc5-native-$token"
$vAdapter = 'lib/versioner/rc5_native_cross_volume_windows_test.go'
$mAdapter = 'lib/model/rc5_native_cross_volume_windows_test.go'
if ((Test-Path $vAdapter) -or (Test-Path $mAdapter)) { throw 'Test adapter unexpectedly exists' }
$mount = $null
$mountAttached = $false
$report = Join-Path $env:RUNNER_TEMP 'rc5-native-cross-volume'
New-Item -ItemType Directory -Force -Path $report | Out-Null
try {
    New-Item -ItemType Directory -Path $src,$dst | Out-Null
    $env:ST_RC5_NATIVE_SOURCE = $src
    $env:ST_RC5_NATIVE_ARCHIVE = $dst
    @'
// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package versioner

import (
    "bytes"
    "crypto/sha256"
    "errors"
    "io"
    "os"
    "path/filepath"
    "sync"
    "syscall"
    "testing"
    "time"

    "github.com/syncthing/syncthing/lib/config"
    "github.com/syncthing/syncthing/lib/fs"
)

type rc5NativeHeldFS struct {
    fs.Filesystem
    entered, release chan struct{}
    once sync.Once
}

func (f *rc5NativeHeldFS) Open(name string) (fs.File, error) {
    file, err := f.Filesystem.Open(name)
    if err != nil || name != "source" {
        return file, err
    }
    return &rc5NativeHeldFile{File: file, holder: f}, nil
}

type rc5NativeHeldFile struct {
    fs.File
    holder *rc5NativeHeldFS
}

// Standard CopyRange performs a full 4 MiB write before its second ReadAt.
// All underlying open, I/O, stat, sync, close and remove calls remain native.
func (f *rc5NativeHeldFile) ReadAt(p []byte, off int64) (int, error) {
    if off >= 4<<20 {
        f.holder.once.Do(func() { close(f.holder.entered) })
        <-f.holder.release
    }
    return f.File.ReadAt(p, off)
}

func rc5NativeRoots(t *testing.T) (string, string) {
    t.Helper()
    makeRoot := func(env string) string {
        base := os.Getenv(env)
        if base == "" {
            t.Fatal("required explicit native test root missing: " + env)
        }
        path, err := os.MkdirTemp(base, "case-")
        if err != nil {
            t.Fatal(err)
        }
        t.Cleanup(func() {
            if err := os.RemoveAll(path); err != nil {
                t.Error(err)
            }
        })
        return path
    }
    src, dst := makeRoot("ST_RC5_NATIVE_SOURCE"), makeRoot("ST_RC5_NATIVE_ARCHIVE")
    if filepath.VolumeName(src) == filepath.VolumeName(dst) {
        t.Fatal("source and archive are on the same drive")
    }
    probe := filepath.Join(src, "probe")
    if err := os.WriteFile(probe, []byte("native probe"), 0600); err != nil {
        t.Fatal(err)
    }
    if err := os.Rename(probe, filepath.Join(dst, "probe")); !errors.Is(err, syscall.Errno(17)) {
        t.Fatalf("expected real ERROR_NOT_SAME_DEVICE (17), got %v", err)
    }
    if err := os.Remove(probe); err != nil {
        t.Fatal(err)
    }
    t.Log("Native cross-volume rename returned ERROR_NOT_SAME_DEVICE (17)")
    return src, dst
}

func rc5NativeHash(t *testing.T, filesystem fs.Filesystem, name string, want []byte) {
    t.Helper()
    fd, err := filesystem.Open(name)
    if err != nil {
        t.Fatal(err)
    }
    h := sha256.New()
    _, err = io.Copy(h, fd)
    if err := errors.Join(err, fd.Close()); err != nil {
        t.Fatal(err)
    }
    expected := sha256.Sum256(want)
    if !bytes.Equal(h.Sum(nil), expected[:]) {
        t.Fatalf("SHA-256 mismatch for %s", name)
    }
    t.Logf("SHA-256 %s = %x", name, expected)
}

func rc5NativeAbsent(t *testing.T, filesystem fs.Filesystem, name string) {
    t.Helper()
    if _, err := filesystem.Lstat(name); !fs.IsNotExist(err) {
        t.Fatalf("expected absent %s: %v", name, err)
    }
}

func rc5NativeWait(t *testing.T, ch <-chan error, label string) {
    t.Helper()
    select {
    case err := <-ch:
        if err != nil {
            t.Fatalf("%s: %v", label, err)
        }
    case <-time.After(20 * time.Second):
        t.Fatalf("%s timed out", label)
    }
}

func rc5NativeMust(t *testing.T, err error) {
    t.Helper()
    if err != nil {
        t.Fatal(err)
    }
}

func TestRC5NativeWindowsArchiveIndependence(t *testing.T) {
    for _, mode := range []string{"trashcan", "simple"} {
        t.Run(mode, func(t *testing.T) {
            srcAPath, dstAPath := rc5NativeRoots(t)
            srcBPath, dstBPath := rc5NativeRoots(t)
            srcA := fs.NewFilesystem(fs.FilesystemTypeBasic, srcAPath)
            dstA := fs.NewFilesystem(fs.FilesystemTypeBasic, dstAPath)
            srcB := fs.NewFilesystem(fs.FilesystemTypeBasic, srcBPath)
            dstB := fs.NewFilesystem(fs.FilesystemTypeBasic, dstBPath)
            a := bytes.Repeat([]byte("native A contents varying bytes."), 400000)
            b := []byte("independent native B")
            rc5NativeMust(t, fs.WriteFile(srcA, "source", a, 0600))
            rc5NativeMust(t, fs.WriteFile(srcB, "source", b, 0600))
            now := time.Now().Truncate(time.Second)
            tagger := TagFilename
            if mode == "trashcan" {
                tagger = func(name, _ string) string { return name }
            }
            target := tagger("source", now.Format(TimeFormat))
            usage, err := dstA.Usage(".")
            rc5NativeMust(t, err)
            if usage.Free < uint64(len(a))+1<<20 {
                t.Fatal("archive volume lacks small fixture reserve")
            }
            if mode == "simple" {
                // Exercise a real free-space refusal, without filling the disk.
                finish, err := prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, srcA, dstA, "source", tagger, nil, now, config.Size{Value: float64(usage.Total)+1})
                if err == nil || finish != nil {
                    t.Fatal("impossible native destination reserve accepted")
                }
                rc5NativeHash(t, srcA, "source", a)
                rc5NativeAbsent(t, dstA, target)
                t.Log("native archive reserve refusal preserved source")
            }
            held := &rc5NativeHeldFS{Filesystem: srcA, entered: make(chan struct{}), release: make(chan struct{})}
            var once sync.Once
            release := func() { once.Do(func(){close(held.release)}) }
            aDone, bDone := make(chan error, 1), make(chan error, 1)
            aExit, bExit := make(chan struct{}), make(chan struct{})
            var aFinish, bFinish func(bool) error
            bStarted := false
            defer func(){
                release()
                <-aExit
                if bStarted { <-bExit }
            }()
            go func(){
                defer close(aExit)
                var err error
                aFinish, err = prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, held, dstA, "source", tagger, nil, now, config.Size{Value: 1})
                aDone <- err
            }()
            select {
            case <-held.entered:
                t.Log("A held after first real 4 MiB write")
            case err := <-aDone:
                t.Fatalf("A completed before barrier: %v", err)
            case <-time.After(20*time.Second):
                t.Fatal("A did not reach second native read")
            }
            bStarted = true
            go func(){
                defer close(bExit)
                var err error
                bFinish, err = prepareReplacementArchiveAt(fs.CopyRangeMethodStandard, srcB, dstB, "source", tagger, nil, now, config.Size{Value: 1})
                bDone <- err
            }()
            rc5NativeWait(t, bDone, "independent archive B while A held")
            rc5NativeAbsent(t, srcB, "source")
            rc5NativeHash(t, dstB, target, b)
            t.Log("B native archive completed before A release")
            rc5NativeMust(t, bFinish(false))
            rc5NativeHash(t, srcB, "source", b)
            rc5NativeAbsent(t, dstB, target)
            t.Log("B native rollback completed before A release")
            release()
            rc5NativeWait(t, aDone, "archive A after release")
            rc5NativeAbsent(t, srcA, "source")
            rc5NativeHash(t, dstA, target, a)
            rc5NativeMust(t, aFinish(false))
            rc5NativeHash(t, srcA, "source", a)
            rc5NativeAbsent(t, dstA, target)
            t.Log("A native archive and rollback verified")
        })
    }
}
'@ | Set-Content -Encoding utf8 $vAdapter
    @'
// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
    "bytes"
    "crypto/sha256"
    "errors"
    "io"
    "os"
    "path/filepath"
    "sync"
    "syscall"
    "testing"
    "time"

    "github.com/syncthing/syncthing/lib/config"
    "github.com/syncthing/syncthing/lib/fs"
    "github.com/syncthing/syncthing/lib/osutil"
    "github.com/syncthing/syncthing/lib/protocol"
    "github.com/syncthing/syncthing/lib/scanner"
)

type rc5NativeHeldFS struct {
    fs.Filesystem
    entered, release chan struct{}
    once sync.Once
}

func (f *rc5NativeHeldFS) Open(name string) (fs.File, error) {
    file, err := f.Filesystem.Open(name)
    if err != nil || name != "source" {
        return file, err
    }
    return &rc5NativeHeldFile{File: file, holder: f}, nil
}

type rc5NativeHeldFile struct {
    fs.File
    holder *rc5NativeHeldFS
}

// Standard CopyRange performs a full 4 MiB write before its second ReadAt.
// All underlying open, I/O, stat, sync, close and remove calls remain native.
func (f *rc5NativeHeldFile) ReadAt(p []byte, off int64) (int, error) {
    if off >= 4<<20 {
        f.holder.once.Do(func() { close(f.holder.entered) })
        <-f.holder.release
    }
    return f.File.ReadAt(p, off)
}

func rc5NativeRoots(t *testing.T) (string, string) {
    t.Helper()
    makeRoot := func(env string) string {
        base := os.Getenv(env)
        if base == "" {
            t.Fatal("required explicit native test root missing: " + env)
        }
        path, err := os.MkdirTemp(base, "case-")
        if err != nil {
            t.Fatal(err)
        }
        t.Cleanup(func() {
            if err := os.RemoveAll(path); err != nil {
                t.Error(err)
            }
        })
        return path
    }
    src, dst := makeRoot("ST_RC5_NATIVE_SOURCE"), makeRoot("ST_RC5_NATIVE_ARCHIVE")
    if filepath.VolumeName(src) == filepath.VolumeName(dst) {
        t.Fatal("source and archive are on the same drive")
    }
    probe := filepath.Join(src, "probe")
    if err := os.WriteFile(probe, []byte("native probe"), 0600); err != nil {
        t.Fatal(err)
    }
    if err := os.Rename(probe, filepath.Join(dst, "probe")); !errors.Is(err, syscall.Errno(17)) {
        t.Fatalf("expected real ERROR_NOT_SAME_DEVICE (17), got %v", err)
    }
    if err := os.Remove(probe); err != nil {
        t.Fatal(err)
    }
    t.Log("Native cross-volume rename returned ERROR_NOT_SAME_DEVICE (17)")
    return src, dst
}

func rc5NativeHash(t *testing.T, filesystem fs.Filesystem, name string, want []byte) {
    t.Helper()
    fd, err := filesystem.Open(name)
    if err != nil {
        t.Fatal(err)
    }
    h := sha256.New()
    _, err = io.Copy(h, fd)
    if err := errors.Join(err, fd.Close()); err != nil {
        t.Fatal(err)
    }
    expected := sha256.Sum256(want)
    if !bytes.Equal(h.Sum(nil), expected[:]) {
        t.Fatalf("SHA-256 mismatch for %s", name)
    }
    t.Logf("SHA-256 %s = %x", name, expected)
}

func rc5NativeAbsent(t *testing.T, filesystem fs.Filesystem, name string) {
    t.Helper()
    if _, err := filesystem.Lstat(name); !fs.IsNotExist(err) {
        t.Fatalf("expected absent %s: %v", name, err)
    }
}

func rc5NativeWait(t *testing.T, ch <-chan error, label string) {
    t.Helper()
    select {
    case err := <-ch:
        if err != nil {
            t.Fatalf("%s: %v", label, err)
        }
    case <-time.After(20 * time.Second):
        t.Fatalf("%s timed out", label)
    }
}

func rc5NativeMust(t *testing.T, err error) {
    t.Helper()
    if err != nil {
        t.Fatal(err)
    }
}

func TestRC5NativeWindowsInstallDuringArchive(t *testing.T) {
    srcPath, dstPath := rc5NativeRoots(t)
    // The model fixture can retain a directory handle after its background runner stops.
    // Like a service shutdown, delete this dedicated folder after the test process exits.
    folderPath, err := os.MkdirTemp(os.Getenv("ST_RC5_NATIVE_SOURCE"), "model-")
    rc5NativeMust(t, err)
    src := fs.NewFilesystem(fs.FilesystemTypeBasic, srcPath)
    dst := fs.NewFilesystem(fs.FilesystemTypeBasic, dstPath)
    payload := bytes.Repeat([]byte("native archival payload ABCD."), 400000)
    rc5NativeMust(t, fs.WriteFile(src, "source", payload, 0600))

    // Construct the standard test runner using a real BasicFilesystem and
    // real SQLite database, then stop background workers as setupSendReceiveFolder does.
    w, fcfg := newDefaultCfgWrapper(t)
    fcfg.FilesystemType = config.FilesystemTypeBasic
    fcfg.Path = folderPath
    fcfg.DisableFsync = false
    setFolder(t, w, fcfg)
    m := setupModel(t, w)
    t.Cleanup(m.evCancel)
    m.cancel()
    <-m.stopped
    r, ok := m.folderRunners.Get(fcfg.ID)
    if !ok {
        t.Fatal("native folder runner missing")
    }
    f := r.(*sendReceiveFolder)
    f.tempPullErrors = make(map[string]string)
    if f.mtimefs.Type() != fs.FilesystemTypeBasic {
        t.Fatal("not a real basic folder")
    }

    held := &rc5NativeHeldFS{Filesystem: src, entered: make(chan struct{}), release: make(chan struct{})}
    var once sync.Once
    release := func(){once.Do(func(){close(held.release)})}
    done, exited := make(chan error, 1), make(chan struct{})
    defer func(){release(); <-exited}()
    go func(){
        defer close(exited)
        done <- osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, held, dst, "source", "archive")
    }()
    select {
    case <-held.entered:
        t.Log("A held after first real 4 MiB write")
    case err := <-done:
        t.Fatalf("archive did not reach barrier: %v", err)
    case <-time.After(20*time.Second):
        t.Fatal("archive did not reach second native read")
    }
    name, data := "target", []byte("native independent installed bytes")
    temp := fs.TempName(name)
    rc5NativeMust(t, fs.WriteFile(f.mtimefs, temp, data, 0600))
    info, err := f.mtimefs.Stat(temp)
    rc5NativeMust(t, err)
    file, err := scanner.CreateFileInfo(info, temp, f.mtimefs, false, false, config.XattrFilter{})
    rc5NativeMust(t, err)
    file.Name = name
    file.Version = protocol.Vector{}.Update(device1.Short())
    file.ModifiedS = 1700000000
    file.ModifiedNs = 0

    dbUpdates := make(chan dbUpdateJob, 1)
    scans := make(chan string, 1)
    installed := make(chan error, 1)
    installExited := make(chan struct{})
    go func(){
        defer close(installExited)
        installed <- f.performFinish(file, protocol.FileInfo{}, false, temp, dbUpdates, scans)
    }()
    defer func(){release(); <-installExited}()
    rc5NativeWait(t, installed, "real NTFS installation while archive held")
    close(dbUpdates)
    changed, err := f.dbUpdaterRoutine(dbUpdates, scans, func(){})
    rc5NativeMust(t, err)
    if changed != 1 {
        t.Fatalf("index updates: %d", changed)
    }
    indexed, ok, err := m.sdb.GetDeviceFile(f.ID, protocol.LocalDeviceID, name)
    rc5NativeMust(t, err)
    if !ok || indexed.IsDeleted() || indexed.Size != int64(len(data)) || !indexed.ModTime().Equal(file.ModTime()) {
        t.Fatalf("index mismatch: %v", indexed)
    }
    rc5NativeHash(t, f.mtimefs, name, data)
    rc5NativeAbsent(t, f.mtimefs, temp)
    t.Log("B native installation and SQLite commit completed before A release")
    release()
    rc5NativeWait(t, done, "real native archive A")
    rc5NativeAbsent(t, src, "source")
    rc5NativeHash(t, dst, "archive", payload)
    rc5NativeMust(t, osutil.RenameOrCopyNoReplace(fs.CopyRangeMethodStandard, dst, src, "archive", "source"))
    rc5NativeHash(t, src, "source", payload)
    rc5NativeAbsent(t, dst, "archive")
    t.Log("A native reverse transfer verified")
}
'@ | Set-Content -Encoding utf8 $mAdapter
    gofmt -w $vAdapter $mAdapter
    if ($LASTEXITCODE -ne 0) { throw 'gofmt failed' }
    go version
    go env CGO_ENABLED
    $logV = Join-Path $report 'versioner.log'
    go test -count=1 -v -timeout=4m -run '^TestRC5NativeWindowsArchiveIndependence$' ./lib/versioner 2>&1 | Tee-Object -FilePath $logV
    if ($LASTEXITCODE -ne 0) { throw 'Native archive test failed' }
    $logM = Join-Path $report 'model.log'
    go test -count=1 -v -timeout=4m -run '^TestRC5NativeWindowsInstallDuringArchive$' ./lib/model 2>&1 | Tee-Object -FilePath $logM
    if ($LASTEXITCODE -ne 0) { throw 'Native SQLite installation test failed' }
    foreach ($check in @(
        @{ Log=$logV; Pattern='--- PASS: TestRC5NativeWindowsArchiveIndependence/trashcan' },
        @{ Log=$logV; Pattern='--- PASS: TestRC5NativeWindowsArchiveIndependence/simple' },
        @{ Log=$logM; Pattern='--- PASS: TestRC5NativeWindowsInstallDuringArchive' }
    )) {
        if (-not (Select-String -Path $check.Log -Pattern $check.Pattern -SimpleMatch)) { throw "Explicit test PASS missing: $($check.Pattern)" }
    }
    # Exercise a genuine nested NTFS mount without modifying any production data.
    $mount = Join-Path $src 'nested-volume'
    New-Item -ItemType Directory -Path $mount | Out-Null
    $volumePath = $volD.Path
    if (-not $volumePath) { throw 'D: volume path unavailable' }
    $mountAttached = $true # fail closed even if mounting reports an error
    mountvol.exe $mount $volumePath
    if ($LASTEXITCODE -ne 0) { throw 'Creating disposable native nested mount failed' }
    try {
        $env:ST_AUDIT136_MOUNT = $mount
        $logFS = Join-Path $report 'mount-identity.log'
        go test -count=1 -v -timeout=4m -run '^TestAudit136(NativeMount|MetadataConfinement)$' ./lib/fs 2>&1 | Tee-Object -FilePath $logFS
        if ($LASTEXITCODE -ne 0) { throw 'Nested mount and metadata tests failed' }
        foreach ($name in @('TestAudit136NativeMount','TestAudit136MetadataConfinement')) {
            if (-not (Select-String -Path $logFS -Pattern "--- PASS: $name" -SimpleMatch)) { throw "Explicit PASS missing: $name" }
        }
    } finally {
        Remove-Item Env:ST_AUDIT136_MOUNT -ErrorAction SilentlyContinue
        mountvol.exe $mount /D
        if ($LASTEXITCODE -ne 0) { throw 'Failed to detach disposable mount; do not descend into it' }
        $mountAttached = $false
        Remove-Item -LiteralPath $mount -Force
    }
} finally {
    Remove-Item -LiteralPath $vAdapter,$mAdapter -Force -ErrorAction SilentlyContinue
    # Both Go test processes have exited. Require real cleanup of the disposable roots;
    # transient external sharing errors may be retried, never ignored.
    if ($mountAttached) { throw 'Nested mount not confirmed detached; refusing recursive cleanup' }
    if ($mount -and (Test-Path -LiteralPath $mount) -and ((Get-Item -LiteralPath $mount -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Nested mount still attached; refusing recursive cleanup' }
    foreach ($root in @($src,$dst)) {
        for ($retry=0; $retry -lt 10 -and (Test-Path -LiteralPath $root); $retry++) {
            try { Remove-Item -LiteralPath $root -Recurse -Force -ErrorAction Stop }
            catch { if ($retry -eq 9) { throw }; Start-Sleep -Milliseconds 500 }
        }
        if (Test-Path -LiteralPath $root) { throw 'Native test root was not cleaned up' }
    }
    Write-Host 'Disposable native source and archive roots removed after process exit'
}
