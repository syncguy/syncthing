#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
baseline=32d648235d933b2e4945d7a33ab13dd64d74e4dd
baseline_dir="$RUNNER_TEMP/rh-memory-baseline"
git fetch --no-tags --depth=1 origin "$baseline"
git worktree add --detach "$baseline_dir" "$baseline"
trap 'git worktree remove --force "$baseline_dir"' EXIT
cp lib/model/rolling_memory_test.go "$baseline_dir/lib/model/rolling_memory_test.go"

go version
uname -m
grep -m1 'model name' /proc/cpuinfo
echo "Baseline SHA: $(git -C "$baseline_dir" rev-parse HEAD)"
echo "Current SHA: $(git rev-parse HEAD)"
echo "Benchmark harness:"
sha256sum lib/model/rolling_memory_test.go "$baseline_dir/lib/model/rolling_memory_test.go"

# Build outside the measured process; keep compiler memory out of RSS.
(cd "$baseline_dir" && go test -c -o "$RUNNER_TEMP/rh-baseline.test" ./lib/model)
go test -c -o "$RUNNER_TEMP/rh-current.test" ./lib/model

run_bench() {
  local label="$1" executable="$2" dir="$3" pattern="$4" expected="$5" log
  log="$RUNNER_TEMP/rh-$label.txt"
  echo "=== $label ==="
  (
    cd "$dir"
    GOMAXPROCS=1 /usr/bin/time -f 'max_rss_kib=%M elapsed_s=%e user_s=%U system_s=%S' \
      "$executable" -test.run '^$' -test.bench "$pattern" \
      -test.benchmem -test.benchtime=100ms -test.count=3 -test.cpu=1 -test.timeout=3m
  ) 2>&1 | tee "$log"
  test "$(grep -c '^BenchmarkRH' "$log")" -eq "$expected"
}

run_bench native-before "$RUNNER_TEMP/rh-baseline.test" "$baseline_dir/lib/model" '^BenchmarkRHNativeMiss$' 6
run_bench native-after "$RUNNER_TEMP/rh-current.test" "$PWD/lib/model" '^BenchmarkRHNativeMiss$' 6
run_bench progress "$RUNNER_TEMP/rh-current.test" "$PWD/lib/model" '^BenchmarkRHProgressTick$' 54
