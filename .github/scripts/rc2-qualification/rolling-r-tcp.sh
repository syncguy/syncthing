#!/usr/bin/env bash
# Run from repository root.
set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- env GITHUB_SHA="$6" timeout --signal=TERM --kill-after=15s 1450s python3 "$1" --original "$2" --modified "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rolling-r-integration.py" "$RUNNER_TEMP/r-bins/original" "$RUNNER_TEMP/r-bins/modified" "$RUNNER_TEMP/r-work" "$RUNNER_TEMP/r-reports" "$GITHUB_SHA" | tee "$RUNNER_TEMP/r-reports/matrix.log"
grep -Fx 'FINAL: 15/15 scenarios PASS; comparisons=9' "$RUNNER_TEMP/r-reports/matrix.log"
