#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
go test -race -count=3 -v ./lib/semaphore | tee /tmp/rolling-semaphore.txt
for testname in TestCapacityDebtExactGrant TestMultiSemaphoreCancellationRollback; do
  test "$(grep -c "^--- PASS: ${testname} " /tmp/rolling-semaphore.txt)" -eq 3
done
