#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/stage10c"
git rev-parse HEAD | tee "$RUNNER_TEMP/stage10c/source.txt"
go version | tee "$RUNNER_TEMP/stage10c/go-version.txt"
go test -p 2 -race -count=3 -v -timeout 10m -run '^Test(RC2Stage10Finder|Finder|WalkWeakSignaturePolicy|RollingFinderCopier|PreferredRollingCandidate|RollingCandidateOrder|StandardBlockPullReorderer|RequestCancellationRetiresAwaiting|RequestLimiterTCPResponses|RequestLimiterOutstandingResponses|PullGeneration|NativeVerifiedWrite|RollingFinderGenerationAfterScan|RollingFinderSourceCloseFailure|RollingFinderDeadlineRemainder)' ./lib/model ./lib/weakhash ./lib/scanner ./lib/protocol 2>&1 | tee "$RUNNER_TEMP/stage10c/tests.log"
for name in TestRC2Stage10FinderOracle TestRC2Stage10FinderMeasuredIO TestFinderFirstTenAndBudgets TestFinderIndependentReadChunks TestWalkWeakSignaturePolicy TestPreferredRollingCandidate TestRollingCandidateOrder TestStandardBlockPullReordererPreparedDevices TestRequestCancellationRetiresAwaiting TestRequestLimiterTCPResponses TestNativeVerifiedWriteExternalMutationBoundary TestPullGenerationDuringRename TestRollingFinderGenerationAfterScan TestRollingFinderSourceCloseFailure; do
  test "$(grep -c "^--- PASS: $name " "$RUNNER_TEMP/stage10c/tests.log")" = 3
done
