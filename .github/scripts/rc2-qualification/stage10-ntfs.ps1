# Run from the repository root.
$ErrorActionPreference = 'Stop'

if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong source revision" }
$reports = Join-Path $env:RUNNER_TEMP 'stage10d'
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
go test -p 2 -count=1 -v -timeout 12m -run '^Test(RC2Stage10WindowsProcessRecovery|RC2Stage10WindowsLockedInstall|InstallRecoveryCommitBoundaries|InstallRecoveryMtimeBoundary|InstallTypeTransitionRecovery|PullCaseOnlyRenameRecovery|NativeVerifiedWriteExternalMutationBoundary)$' ./lib/model 2>&1 | Tee-Object "$reports/native.log"
if ($LASTEXITCODE -ne 0) { throw "Native qualification failed" }
foreach ($boundary in @('putkv','rename','chtimes','update','deletekv')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "STAGE10_EXIT after $boundary pid=")) { throw "No child exit at $boundary" }
  if (-not (Select-String -Path "$reports/native.log" -Pattern "STAGE10_RECOVER after $boundary parent pid=")) { throw "No parent recovery at $boundary" }
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^    --- PASS: TestRC2Stage10WindowsProcessRecovery/$boundary ")) { throw "Missing process boundary PASS: $boundary" }
}
foreach ($name in @('TestRC2Stage10WindowsProcessRecovery','TestRC2Stage10WindowsLockedInstall','TestInstallRecoveryCommitBoundaries','TestInstallRecoveryMtimeBoundary','TestInstallTypeTransitionRecovery','TestPullCaseOnlyRenameRecovery','TestNativeVerifiedWriteExternalMutationBoundary')) {
  if (-not (Select-String -Path "$reports/native.log" -Pattern "^--- PASS: $name ")) { throw "Missing PASS: $name" }
}
go test -p 2 -count=1 -v -timeout 8m ./internal/db/sqlite 2>&1 | Tee-Object "$reports/sqlite.log"
if ($LASTEXITCODE -ne 0) { throw "SQLite CGO tests failed" }
