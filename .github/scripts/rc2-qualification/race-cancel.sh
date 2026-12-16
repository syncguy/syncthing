#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
go test -race -count=10 -timeout=5m -v ./lib/model -run '^TestRollingFinder(CancelsOnFileFailure|AlreadyFailed)$' | tee /tmp/rolling-cancel.txt
test "$(grep -c '^--- PASS: TestRollingFinderCancelsOnFileFailure ' /tmp/rolling-cancel.txt)" -eq 10
test "$(grep -c '^--- PASS: TestRollingFinderAlreadyFailed ' /tmp/rolling-cancel.txt)" -eq 10
