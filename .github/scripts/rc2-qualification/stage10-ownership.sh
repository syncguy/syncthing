#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/stage10a"
git rev-parse HEAD | tee "$RUNNER_TEMP/stage10a/source.txt"
go version | tee "$RUNNER_TEMP/stage10a/go-version.txt"
go test -p 2 -race -count=3 -v -timeout 8m -run '^Test(RC2Stage10CancelOwnership|RC2Stage10SaturatedRemainderChannel|RollingFinderPipeline|RollingFinderUnknownAndReservedSpace|RollingFinderVolumeKey|RollingFinderRequestTimeout|RollingCoordinator|RollingPolicy|RollingFinderDeadlineRemainder|RollingFinderBlockedDiagnostic|PullOwnership|FileContextCancellation)' ./lib/model 2>&1 | tee "$RUNNER_TEMP/stage10a/ownership.log"
test "$(grep -c '^--- PASS: TestRollingPolicyComparisonSameInput ' "$RUNNER_TEMP/stage10a/ownership.log")" = 3
for phase in waiting frozen return; do
  test "$(grep -c "^    --- PASS: TestRC2Stage10CancelOwnership/$phase " "$RUNNER_TEMP/stage10a/ownership.log")" = 3
done
test "$(grep -c '^--- PASS: TestRC2Stage10SaturatedRemainderChannel ' "$RUNNER_TEMP/stage10a/ownership.log")" = 3
