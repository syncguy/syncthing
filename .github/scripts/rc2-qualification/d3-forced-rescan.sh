#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/d3-rescan"
git rev-parse HEAD | tee "$RUNNER_TEMP/d3-rescan/source.txt"
go version | tee "$RUNNER_TEMP/d3-rescan/go-version.txt"
cp .github/scripts/rc2-d3-forced-rescan_test.go lib/model/rc2_d3_forced_rescan_test.go
gofmt -w lib/model/rc2_d3_forced_rescan_test.go
git diff --exit-code
go test -p 2 -race -count=1 -v -timeout 5m -run '^TestForcedRescanWhileInstallPending$' ./lib/model 2>&1 | tee "$RUNNER_TEMP/d3-rescan/test.log"
grep -q '^--- PASS: TestForcedRescanWhileInstallPending ' "$RUNNER_TEMP/d3-rescan/test.log"
