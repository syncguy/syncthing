# Run from the repository root.
$ErrorActionPreference = 'Stop'

if ((git rev-parse HEAD) -ne $env:GITHUB_SHA) { throw "Wrong source revision" }
$reports = Join-Path $env:RUNNER_TEMP 'd3-types'
New-Item -ItemType Directory -Path $reports -Force | Out-Null
git rev-parse HEAD | Set-Content "$reports/source.txt"
go version | Set-Content "$reports/go-version.txt"
go test -p 2 -count=1 -v -timeout 5m -run '^(TestInstallTypeTransitionRecovery|TestInstallRecoveryMtimeBoundary|TestInstallRecoveryExactGrant|TestInstallRecoveryCommitBoundaries|TestInstallRecoveryRevertBarrier|TestInstallRecoveryRescanNewTicket|TestInstallRecoveryRescanRetryTimer|TestRollingFinderSourceCloseFailure|TestPullDeletionIOFailure|TestTemporarySyncCloseErrors|TestNativeVerifiedWriteAfterSourceMutation|TestNativeVerifiedWriteExternalMutationBoundary|TestPullGenerationDuringRename|TestPullGenerationBeforeInstall|TestRequestLimiterLifecycle|TestRequestLimiterOutstandingResponses|TestRequestLimiterTCPResponses|TestDeviceDownloadStateFolderLifecycle|TestProgressEmitterFolderResubscribe|TestProgressEmitterRegistrationCadence|TestProgressEmitterTCPFolderLifecycle|TestProgressEmitterIncomingPromotion|TestProgressEmitterOutgoingPromotionGate|TestProgressEmitterBlockedSendDisable|TestProgressEmitterInterruptedForget|TestPullRenameVerifiedFallback|TestPullCaseOnlyRenameRejectsChangedSource|TestPullCaseOnlyRenameRecovery|TestIndexReceiptMetadataFailure|TestIndexReceiptReusedAndZeroThroughCommit|TestIndexReceiptRenamePair|TestIndexReceiptSources|TestRollingFinderWriteDeadline|TestRollingFinderDeadlineRemainder|TestRollingFinderBlockedDiagnostic|TestRollingFinderHeartbeat|TestRollingCoordinatorTimeout)$' ./lib/model 2>&1 | Tee-Object "$reports/test.log"
if ($LASTEXITCODE -ne 0) { throw "Type transition test failed" }
foreach ($test in @('TestInstallTypeTransitionRecovery', 'TestInstallRecoveryMtimeBoundary', 'TestInstallRecoveryExactGrant', 'TestInstallRecoveryCommitBoundaries', 'TestInstallRecoveryRevertBarrier', 'TestInstallRecoveryRescanNewTicket', 'TestInstallRecoveryRescanRetryTimer', 'TestRollingFinderSourceCloseFailure', 'TestPullDeletionIOFailure', 'TestTemporarySyncCloseErrors', 'TestNativeVerifiedWriteAfterSourceMutation', 'TestNativeVerifiedWriteExternalMutationBoundary', 'TestPullGenerationDuringRename', 'TestPullGenerationBeforeInstall', 'TestRequestLimiterLifecycle', 'TestRequestLimiterOutstandingResponses', 'TestRequestLimiterTCPResponses', 'TestDeviceDownloadStateFolderLifecycle', 'TestProgressEmitterFolderResubscribe', 'TestProgressEmitterRegistrationCadence', 'TestProgressEmitterTCPFolderLifecycle', 'TestProgressEmitterIncomingPromotion', 'TestProgressEmitterOutgoingPromotionGate', 'TestProgressEmitterBlockedSendDisable', 'TestProgressEmitterInterruptedForget', 'TestPullRenameVerifiedFallback', 'TestPullCaseOnlyRenameRejectsChangedSource', 'TestPullCaseOnlyRenameRecovery', 'TestIndexReceiptMetadataFailure', 'TestIndexReceiptReusedAndZeroThroughCommit', 'TestIndexReceiptRenamePair', 'TestIndexReceiptSources', 'TestRollingFinderWriteDeadline', 'TestRollingFinderDeadlineRemainder', 'TestRollingFinderBlockedDiagnostic', 'TestRollingFinderHeartbeat', 'TestRollingCoordinatorTimeout')) {
  if (-not (Select-String -Path "$reports/test.log" -Pattern "^--- PASS: $test ")) { throw "Missing $test PASS" }
}
go test -p 2 -count=1 -v -timeout 5m -run '^TestReplacementArchive(SameSecond|Rollback|CopyReserve|CopyFaults)$' ./lib/versioner 2>&1 | Tee-Object "$reports/archive.log"
if ($LASTEXITCODE -ne 0) { throw "Archive qualification failed" }
foreach ($test in @('TestReplacementArchiveSameSecond', 'TestReplacementArchiveRollback', 'TestReplacementArchiveCopyReserve', 'TestReplacementArchiveCopyFaults')) {
  if (-not (Select-String -Path "$reports/archive.log" -Pattern "^--- PASS: $test ")) { throw "Missing $test PASS" }
}
if ($env:RUNNER_OS -eq 'Linux') {
  $env:ST_RC2_REQUIRE_CROSS_VOLUME = '1'
  go test -p 2 -count=1 -v -timeout 5m -run '^TestReplacementArchiveCrossVolume$' ./lib/versioner 2>&1 | Tee-Object "$reports/cross-volume.log"
  if ($LASTEXITCODE -ne 0) { throw "Native cross-volume qualification failed" }
  if (-not (Select-String -Path "$reports/cross-volume.log" -Pattern '^--- PASS: TestReplacementArchiveCrossVolume ')) { throw "Missing native cross-volume PASS" }
}
go test -p 2 -count=10 -v -timeout 5m -run '^TestInstallTypeTransitionRecovery$/^ignored-child$' ./lib/model 2>&1 | Tee-Object "$reports/ignored-child-repeats.log"
if ($LASTEXITCODE -ne 0) { throw "Repeated ignored-child test failed" }
if (@(Select-String -Path "$reports/ignored-child-repeats.log" -Pattern '^    --- PASS: TestInstallTypeTransitionRecovery/ignored-child ').Count -ne 10) { throw "Missing ten ignored-child PASS results" }
