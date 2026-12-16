#!/usr/bin/env bash
# Run from repository root.
set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 420s python3 "$1" --original "$2" --modified "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rolling-r-rollback-unique.py" "$RUNNER_TEMP/r-bins/original" "$RUNNER_TEMP/r-bins/modified" "$RUNNER_TEMP/r-rollback" "$RUNNER_TEMP/r-reports" | tee "$RUNNER_TEMP/r-reports/rollback.log"
grep -Fx 'FINAL: unique rollback PASS' "$RUNNER_TEMP/r-reports/rollback.log"
