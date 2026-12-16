#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 420s python3 "$1" --original "$2" --modified "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rolling-r-rollback-unique.py" "$RUNNER_TEMP/stage10b-bins/original" "$RUNNER_TEMP/stage10b-bins/modified" "$RUNNER_TEMP/stage10b-rollback" "$RUNNER_TEMP/stage10b" 2>&1 | tee "$RUNNER_TEMP/stage10b/rollback.log"
grep -Fx 'FINAL: unique rollback PASS' "$RUNNER_TEMP/stage10b/rollback.log"
