# Run from the repository root.
$ErrorActionPreference = 'Stop'

if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong revision" }
$reports = Join-Path $env:RUNNER_TEMP 'stage11-windows'
New-Item -ItemType Directory -Force $reports | Out-Null
git rev-parse HEAD | Tee-Object "$reports/source.txt"
go version | Tee-Object "$reports/go-version.txt"
$drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($env:TEMP))
"Native test volume: $($drive.Name) filesystem=$($drive.DriveFormat)" | Tee-Object "$reports/environment.txt"
if ($drive.DriveFormat -ne 'NTFS') { throw "NOT TESTED: native NTFS unavailable" }
if ($env:CGO_ENABLED -eq '1') {
  if (-not (Get-Command gcc -ErrorAction SilentlyContinue)) {
    if (Test-Path 'C:\mingw64\bin\gcc.exe') { $env:PATH = "C:\mingw64\bin;$env:PATH" }
  }
  if (-not (Get-Command gcc -ErrorAction SilentlyContinue)) { throw "NOT TESTED: GCC unavailable" }
  gcc --version | Tee-Object -Append "$reports/environment.txt"
}
go env GOOS GOARCH CGO_ENABLED CC | Tee-Object -Append "$reports/environment.txt"
if ((go env GOOS) -ne 'windows' -or (go env GOARCH) -ne 'amd64' -or (go env CGO_ENABLED) -ne $env:CGO_ENABLED) { throw "NOT TESTED: backend environment mismatch" }
$files = go list -f '{{join .GoFiles " "}}' ./internal/db/sqlite
if ($LASTEXITCODE -ne 0) { throw "go list failed" }
if ($env:CGO_ENABLED -eq '1' -and ($files -notmatch 'db_open_cgo.go' -or $files -match 'db_open_nocgo.go')) { throw "CGO backend not selected" }
if ($env:CGO_ENABLED -eq '0' -and ($files -notmatch 'db_open_nocgo.go' -or $files -match 'db_open_cgo.go')) { throw "modernc backend not selected" }
$files | Tee-Object -Append "$reports/environment.txt"
go run build.go assets
if ($LASTEXITCODE -ne 0) { throw "Assets failed" }
go test -p 2 -count=1 -timeout=15m ./lib/protocol ./lib/scanner ./internal/db/sqlite ./lib/model ./lib/config ./lib/api ./lib/weakhash ./lib/versioner ./lib/fs ./lib/semaphore 2>&1 | Tee-Object "$reports/tests.log"
if ($LASTEXITCODE -ne 0) { throw "Windows regressions failed" }
go test -p 2 -count=3 -v -timeout=5m -run '^Test(ProgressEmitterBlockedSendDisable|RC2Stage10CancelOwnership|RC2Stage10SaturatedRemainderChannel|RollingFinderVolumeKey|RC2Stage10FinderMeasuredIO)$' ./lib/model 2>&1 | Tee-Object "$reports/targeted.log"
if ($LASTEXITCODE -ne 0) { throw "Windows targeted tests failed" }
foreach ($name in @('TestProgressEmitterBlockedSendDisable','TestRC2Stage10CancelOwnership','TestRC2Stage10SaturatedRemainderChannel','TestRollingFinderVolumeKey','TestRC2Stage10FinderMeasuredIO')) {
  if (@(Select-String -Path "$reports/targeted.log" -Pattern "^--- PASS: $name ").Count -ne 3) { throw "Missing repeated PASS: $name" }
}
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$env:RUNNER_TEMP/stage11-test.exe" ./cmd/syncthing
if ($LASTEXITCODE -ne 0) { throw "Build failed" }
& "$env:RUNNER_TEMP/stage11-test.exe" --version | Tee-Object "$reports/version.txt"
if ($LASTEXITCODE -ne 0) { throw "Version failed" }
Get-FileHash -Algorithm SHA256 "$env:RUNNER_TEMP/stage11-test.exe" | Format-List | Out-File "$reports/binary-sha256.txt"
