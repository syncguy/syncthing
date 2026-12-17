#!/usr/bin/env bash
# Run from repository root.
set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/r-faults"
git rev-parse HEAD | tee "$RUNNER_TEMP/r-faults/source.txt"
go version | tee "$RUNNER_TEMP/r-faults/go-version.txt"
cp .github/scripts/rolling-r-qualification_test.go lib/model/rolling_r_qualification_test.go
cp .github/scripts/rolling-db-gc_test.go internal/db/sqlite/rolling_r_db_gc_test.go
gofmt -w lib/model/rolling_r_qualification_test.go internal/db/sqlite/rolling_r_db_gc_test.go
git diff --exit-code
go test -p 2 -race -count=3 -v -timeout 8m -run '^Test(RollingQualification|RollingCoordinator|IndexReceipt|InstallRecovery|InstallReplacement|PullGeneration|FileContextCancellation|ProgressEmitterTCPFolderLifecycle|RollingFinderWriteDeadline|RollingFinderDeadlineRemainder|RollingFinderBlockedDiagnostic|RollingFinderHeartbeat|PullCaseOnlyRenameRecovery)' ./lib/model 2>&1 | tee "$RUNNER_TEMP/r-faults/model.log"
for name in RollingQualificationFolderContextCancellation RollingQualificationWriteFailure RollingQualificationENOSPCReleasesActiveImage RollingCoordinatorTimeout RollingCoordinatorReadyCompetitor IndexReceiptReusedAndZeroThroughCommit InstallRecoverySQLiteRestart InstallReplacementRollback PullGenerationAfterCommit ProgressEmitterTCPFolderLifecycle IndexReceiptMetadataFailure IndexReceiptRenamePair IndexReceiptSources RollingFinderWriteDeadline RollingFinderDeadlineRemainder RollingFinderBlockedDiagnostic RollingFinderHeartbeat PullCaseOnlyRenameRecovery; do
  test "$(grep -c "^--- PASS: Test${name} " "$RUNNER_TEMP/r-faults/model.log")" -eq 3
done
go test -p 2 -race -count=50 -v -timeout 5m -run '^TestProgressEmitterBlockedSendDisable$' ./lib/model | tee "$RUNNER_TEMP/r-faults/progress-replay.log"
test "$(grep -c '^--- PASS: TestProgressEmitterBlockedSendDisable ' "$RUNNER_TEMP/r-faults/progress-replay.log")" -eq 50
go test -p 2 -race -count=5 -v -timeout 6m -run '^TestRollingDBSharedUpdateGC$' ./internal/db/sqlite 2>&1 | tee "$RUNNER_TEMP/r-faults/sqlite.log"
test "$(grep -c '^--- PASS: TestRollingDBSharedUpdateGC ' "$RUNNER_TEMP/r-faults/sqlite.log")" -eq 5
for marker in 'shared blocklist: 8 concurrent' 'delete/reinsert: collected' 'SQLite integrity_check=ok'; do
  test "$(grep -cF "$marker" "$RUNNER_TEMP/r-faults/sqlite.log")" -eq 5
done
go test -race -count=3 -v ./lib/semaphore | tee "$RUNNER_TEMP/r-faults/semaphore.log"
for name in CapacityDebtExactGrant MultiSemaphoreCancellationRollback; do
  test "$(grep -c "^--- PASS: Test${name} " "$RUNNER_TEMP/r-faults/semaphore.log")" -eq 3
done
