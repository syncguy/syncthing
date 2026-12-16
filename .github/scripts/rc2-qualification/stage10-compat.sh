#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 1550s python3 "$1" --original "$2" --historical "$3" --candidate "$4" --work "$5" --reports "$6"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage10-compat.py" "$RUNNER_TEMP/stage10b-bins/original" "$RUNNER_TEMP/stage10b-bins/historical" "$RUNNER_TEMP/stage10b-bins/modified" "$RUNNER_TEMP/stage10b-work" "$RUNNER_TEMP/stage10b" 2>&1 | tee "$RUNNER_TEMP/stage10b/matrix.log"
grep -Fx 'FINAL: O/M/R pair matrix 18/18 PASS' "$RUNNER_TEMP/stage10b/matrix.log"
