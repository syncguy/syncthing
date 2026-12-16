#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
reports="$RUNNER_TEMP/stage11-cost"
mkdir -p "$reports"
{
  go version
  go env GOOS GOARCH CGO_ENABLED CC
  uname -a
  grep -m1 'model name' /proc/cpuinfo
  git rev-parse HEAD
} | tee "$reports/environment.txt"
git worktree add --detach "$RUNNER_TEMP/stage11-before" "$BEFORE_M3"
git worktree add --detach "$RUNNER_TEMP/stage11-native-before" "$NATIVE_BASE"
cp lib/model/rc2_stage11_cost_test.go "$RUNNER_TEMP/stage11-before/lib/model/"
cp lib/model/rolling_memory_test.go "$RUNNER_TEMP/stage11-native-before/lib/model/"
sha256sum lib/model/rc2_stage11_cost_test.go "$RUNNER_TEMP/stage11-before/lib/model/rc2_stage11_cost_test.go" lib/model/rolling_memory_test.go "$RUNNER_TEMP/stage11-native-before/lib/model/rolling_memory_test.go" | tee "$reports/harness-sha256.txt"
(
  cd "$RUNNER_TEMP/stage11-before"
  test "$(git rev-parse HEAD)" = "$BEFORE_M3"
  go test -p 2 -c -o "$RUNNER_TEMP/stage11-before.test" ./lib/model
)
(
  cd "$RUNNER_TEMP/stage11-native-before"
  test "$(git rev-parse HEAD)" = "$NATIVE_BASE"
  go test -p 2 -c -o "$RUNNER_TEMP/stage11-native-before.test" ./lib/model
)
go test -p 2 -c -o "$RUNNER_TEMP/stage11-current.test" ./lib/model
printf 'progress baseline=%s\nnative baseline=%s\ncandidate=%s\n' "$BEFORE_M3" "$NATIVE_BASE" "$GITHUB_SHA" | tee "$reports/revisions.txt"
for rep in 1 2 3; do
  order="before current"
  if [ "$rep" = 2 ]; then order="current before"; fi
  for kind in $order; do
    dir="$GITHUB_WORKSPACE"
    if [ "$kind" = before ]; then dir="$RUNNER_TEMP/stage11-before"; fi
    (
      cd "$dir"
      "$RUNNER_TEMP/stage11-$kind.test" -test.run '^$' -test.bench '^BenchmarkRC2Stage11ProgressCost$' -test.benchtime=200x -test.benchmem -test.cpu=1 -test.timeout=4m
    ) 2>&1 | tee "$reports/progress-$kind-$rep.txt"
    test "$(grep -c '^BenchmarkRC2Stage11ProgressCost/' "$reports/progress-$kind-$rep.txt")" = 29
  done
  for kind in $order; do
    dir="$GITHUB_WORKSPACE"
    binary="$RUNNER_TEMP/stage11-current.test"
    if [ "$kind" = before ]; then dir="$RUNNER_TEMP/stage11-native-before"; binary="$RUNNER_TEMP/stage11-native-before.test"; fi
    (
      cd "$dir"
      /usr/bin/time -f 'max_rss_kib=%M elapsed_s=%e user_s=%U system_s=%S' "$binary" -test.run '^$' -test.bench '^BenchmarkRHNativeMiss$' -test.benchtime=100ms -test.benchmem -test.cpu=1 -test.timeout=3m
    ) 2>&1 | tee "$reports/native-$kind-$rep.txt"
    test "$(grep -c '^BenchmarkRHNativeMiss/' "$reports/native-$kind-$rep.txt")" = 2
  done
done
