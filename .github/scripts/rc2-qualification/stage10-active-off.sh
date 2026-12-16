#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 650s python3 "$1" --source "$2" --gated "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rolling-r-active-off.py" "$RUNNER_TEMP/r-active-bins/source" "$RUNNER_TEMP/r-active-bins/gated" "$RUNNER_TEMP/r-active-work" "$RUNNER_TEMP/r-active-reports" | tee "$RUNNER_TEMP/r-active-reports/matrix.log"
grep -Fx 'FINAL: active OFF 2/2 PASS' "$RUNNER_TEMP/r-active-reports/matrix.log"
