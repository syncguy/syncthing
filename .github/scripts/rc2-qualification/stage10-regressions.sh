#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
go test -p 2 -count=1 -v -timeout 8m -run '^Test(RollingFinderCopier|WeakHash|WeakHintsInherited|WalkWeakSignaturePolicy|HandleFileWithTemp|Encrypted|EnDecrypt|ClusterConfigEncrypted|DeletedNotLocallyChangedReceiveEncrypted|IndexReceiptMetadataFailure|PullCaseOnlyRename|PullRenameVerifiedFallback|TempLifecycle)' ./lib/model ./lib/protocol ./lib/scanner ./internal/db/sqlite 2>&1 | tee "$RUNNER_TEMP/stage10b/regressions.log"
for name in TestRollingFinderCopier TestWeakHashTempReuseWhileSearchOff TestWeakHashMergeGeometryAndUnknownFields TestWalkWeakSignaturePolicy TestHandleFileWithTemp TestEncryptedFileInfoConsistency TestEncryptedShortResponse TestClusterConfigEncrypted TestIndexReceiptMetadataFailure TestPullCaseOnlyRenameRecovery TestPullRenameVerifiedFallback TestTempLifecycleReplacementDuringDiscard; do
  grep -q "^--- PASS: $name " "$RUNNER_TEMP/stage10b/regressions.log"
done
