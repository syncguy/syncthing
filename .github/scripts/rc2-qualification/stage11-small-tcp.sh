#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 650s python3 "$1" --original "$2" --candidate "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage11-small-files.py" "$RUNNER_TEMP/stage11-small-bins/original" "$RUNNER_TEMP/stage11-small-bins/candidate" "$RUNNER_TEMP/stage11-small-work" "$RUNNER_TEMP/stage11-small" 2>&1 | tee "$RUNNER_TEMP/stage11-small/tcp.log"
grep -Fx 'FINAL: small-file TCP 6/6 PASS' "$RUNNER_TEMP/stage11-small/tcp.log"
