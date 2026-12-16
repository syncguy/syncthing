# Run from the repository root.
$ErrorActionPreference = 'Stop'

if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong source revision" }
$reports = Join-Path $env:RUNNER_TEMP 'audit048-3'
New-Item -ItemType Directory -Force -Path $reports | Out-Null
git rev-parse HEAD | Tee-Object "$reports/source.txt"
go version | Tee-Object "$reports/go-version.txt"
$drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($env:TEMP))
"Native test volume: $($drive.Name) filesystem=$($drive.DriveFormat)" | Tee-Object "$reports/environment.txt"
if ($drive.DriveFormat -ne 'NTFS') { throw "NOT TESTED: native NTFS unavailable" }
if (-not (Get-Command gcc -ErrorAction SilentlyContinue)) {
  if (Test-Path 'C:\mingw64\bin\gcc.exe') { $env:PATH = "C:\mingw64\bin;$env:PATH" }
}
if (-not (Get-Command gcc -ErrorAction SilentlyContinue)) { throw "NOT TESTED: native GCC unavailable" }
gcc --version | Tee-Object -Append "$reports/environment.txt"
go env GOOS GOARCH CGO_ENABLED CC | Tee-Object -Append "$reports/environment.txt"
if ((go env CGO_ENABLED) -ne '1' -or (go env GOOS) -ne 'windows') { throw "NOT TESTED: CGO/Windows unavailable" }
$files = go list -f '{{join .GoFiles " "}}' ./internal/db/sqlite
if ($LASTEXITCODE -ne 0 -or $files -notmatch 'db_open_cgo.go' -or $files -match 'db_open_nocgo.go') { throw "NOT TESTED: CGO SQLite driver not selected" }
$files | Tee-Object -Append "$reports/environment.txt"
$secondary = $null
foreach ($candidate in [IO.DriveInfo]::GetDrives()) {
  if ($candidate.Name -ne $drive.Name -and $candidate.IsReady -and $candidate.DriveType -eq 'Fixed' -and $candidate.DriveFormat -eq 'NTFS') {
    $dir = Join-Path $candidate.RootDirectory.FullName "syncthing-audit053-$env:GITHUB_RUN_ID-$env:GITHUB_RUN_ATTEMPT"
    try {
      $secondary = (New-Item -ItemType Directory -Path $dir -ErrorAction Stop).FullName
      break
    } catch { Write-Host "Secondary NTFS root not writable: $($candidate.Name)" }
  }
}
if ($secondary) { $env:ST_AUDIT053_SECOND_VOLUME = $secondary }
else { "NOT TESTED: no writable independent NTFS volume" | Tee-Object -Append "$reports/environment.txt" }
try {
  go test -p 2 -count=1 -v -timeout 12m -run '^(TestAudit048WindowsPreservedBasisRecovery|TestAudit052WindowsDirectoryDependencyRecovery|TestAudit053WindowsManualRestoreRecovery|TestAudit053WindowsRenameGuardProcessRecovery|TestAudit056WindowsObservedSourceRestart|TestAudit060WindowsDeferredCleanup|TestAudit060WindowsRestoreJournalClear)$' ./lib/model 2>&1 | Tee-Object "$reports/native.log"
  $nativeExit = $LASTEXITCODE
} finally {
  if ($secondary) { Remove-Item -LiteralPath $secondary -Recurse -Force }
}
if ($nativeExit -ne 0) { throw "Native regression failed" }
foreach ($boundary in @('archive-before-install','conflict-before-install')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "STAGE10_EXIT after $boundary pid=")) { throw "No child exit at $boundary" }
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^    --- PASS: TestAudit048WindowsPreservedBasisRecovery/$boundary ")) { throw "Missing process boundary PASS: $boundary" }
}
foreach ($case in @('archive-missing','archive-replaced','archive-equal-substitute','simple-before-receipt','simple-after-install','staggered-before-receipt','staggered-before-install','staggered-after-install','trashcan-before-receipt','trashcan-before-install','trashcan-after-install')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^    --- PASS: TestAudit048WindowsPreservedBasisRecovery/$case ")) { throw "Missing archive negative control: $case" }
}
if (@(Select-String -Path "$reports/native.log" -Pattern 'AUDIT052 independent Q advanced, recovered image committed once').Count -lt 10) { throw "Missing Q progression evidence" }
if (-not (Select-String -Path "$reports/native.log" -Pattern 'STAGE10_EXIT after dependent-child-removed pid=')) { throw "Missing child-removal process exit" }
if (-not (Select-String -Path "$reports/native.log" -Pattern '^--- PASS: TestAudit052WindowsDirectoryDependencyRecovery ')) { throw "Missing dependency recovery PASS" }
foreach ($test in @('TestAudit053WindowsManualRestoreRecovery','TestAudit053WindowsRenameGuardProcessRecovery','TestAudit056WindowsObservedSourceRestart')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^--- PASS: $test ")) { throw "Missing native PASS: $test" }
}
foreach ($case in @('TestAudit060WindowsDeferredCleanup/install','TestAudit060WindowsDeferredCleanup/restore','TestAudit060WindowsDeferredCleanup/control','TestAudit060WindowsRestoreJournalClear/before-delete','TestAudit060WindowsRestoreJournalClear/after-delete')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^    --- PASS: $case ")) { throw "Missing audit 060 PASS: $case" }
}
foreach ($boundary in @('deferred-cleanup-install','deferred-cleanup-restore','restore-before-delete','restore-after-delete')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "STAGE10_EXIT after $boundary pid=")) { throw "Missing audit 060 process exit: $boundary" }
}
