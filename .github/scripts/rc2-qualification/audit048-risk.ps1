# Run from the repository root.
$ErrorActionPreference = 'Stop'

if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong source revision" }
$reports = Join-Path $env:RUNNER_TEMP ('audit' + $env:RISK)
New-Item -ItemType Directory -Force -Path $reports | Out-Null
git rev-parse HEAD | Tee-Object "$reports/source.txt"
go version | Tee-Object "$reports/go-version.txt"
if ($env:RISK -eq '048-2') {
  $tests = @('TestAudit048RenameRetainsModifiedSource','TestAudit048RenameGuardSurvivesReopen','TestAudit053RenameProtectionFault','TestAudit053DirectoryPreparationFailure','TestAudit056ObservedMismatchPreservesSource')
  $pkg = './lib/model'
} elseif ($env:RISK -eq '048-4') {
  $tests = @('TestAudit048MissingVersionPreservesCurrent','TestAudit048RestoreFaultRetainsBothVersions','TestAudit056EarlyRestoreCopy')
  $pkg = './lib/versioner'
} else { throw "Unknown risk" }
$pattern = "^(" + ($tests -join "|") + ")$"
go test -p 2 -count=1 -v -timeout 8m -run $pattern $pkg 2>&1 | Tee-Object "$reports/test.log"
if ($LASTEXITCODE -ne 0) { throw "Regression failed: $env:RISK" }
foreach ($test in $tests) {
  if (-not (Select-String -Path "$reports/test.log" -Pattern "^--- PASS: $test ")) { throw "Missing expected test PASS: $test" }
}
