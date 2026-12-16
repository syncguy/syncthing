#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/stage11-small" "$RUNNER_TEMP/stage11-small-bins"
{
  git rev-parse HEAD
  go version
  go env GOOS GOARCH CGO_ENABLED
  uname -a
  grep -m1 'model name' /proc/cpuinfo
  go list -f '{{join .GoFiles " "}}' ./internal/db/sqlite
} | tee "$RUNNER_TEMP/stage11-small/environment.txt"
go test -p 2 -v -count=3 -timeout=5m -run '^TestRC2Stage11KVCost$' ./internal/db/sqlite 2>&1 | tee "$RUNNER_TEMP/stage11-small/kv.log"
test "$(grep -c 'KV_COST intent=false files=64' "$RUNNER_TEMP/stage11-small/kv.log")" = 3
test "$(grep -c 'KV_COST intent=true files=64' "$RUNNER_TEMP/stage11-small/kv.log")" = 3
