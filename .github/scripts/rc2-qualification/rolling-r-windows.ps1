$ErrorActionPreference = 'Stop'
if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong revision" }
$reports = Join-Path $env:RUNNER_TEMP 'r-windows'
New-Item -ItemType Directory -Force $reports | Out-Null
git rev-parse HEAD | Tee-Object "$reports/source.txt"
go version | Tee-Object "$reports/go-version.txt"
go test -count=50 -v -timeout=5m -run '^TestProgressEmitterBlockedSendDisable$' ./lib/model 2>&1 | Tee-Object "$reports/progress-replay.log"
if ($LASTEXITCODE -ne 0) { throw "Progress replay stress failed" }
if (@(Select-String -Path "$reports/progress-replay.log" -Pattern '^--- PASS: TestProgressEmitterBlockedSendDisable ').Count -ne 50) { throw "Incomplete progress replay stress" }
go test -count=1 -timeout=12m ./lib/fs ./lib/osutil ./lib/semaphore ./internal/db/sqlite ./lib/model ./lib/versioner 2>&1 | Tee-Object "$reports/tests.log"
if ($LASTEXITCODE -ne 0) { throw "Windows tests failed" }
go run build.go assets
if ($LASTEXITCODE -ne 0) { throw "Assets failed" }
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$env:RUNNER_TEMP/r-test.exe" ./cmd/syncthing
if ($LASTEXITCODE -ne 0) { throw "Build failed" }
& "$env:RUNNER_TEMP/r-test.exe" --version | Tee-Object "$reports/version.txt"
if ($LASTEXITCODE -ne 0) { throw "Version failed" }
Get-FileHash -Algorithm SHA256 "$env:RUNNER_TEMP/r-test.exe" | Format-List | Out-File "$reports/binary-sha256.txt"

go test -count=1 -v -timeout=8m -run '^TestRenameCoordination' ./lib/osutil ./lib/versioner ./lib/model 2>&1 | Tee-Object "$reports/rename-coordination.log"
if ($LASTEXITCODE -ne 0) { throw "Rename coordination failed" }
