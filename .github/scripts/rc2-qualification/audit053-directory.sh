#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 540s python3 "$1" --binary "$2" --work "$3" --reports "$4"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-audit053-directory.py" "$RUNNER_TEMP/audit053-syncthing" "$RUNNER_TEMP/audit053-work" "$RUNNER_TEMP/audit053" 2>&1 | tee "$RUNNER_TEMP/audit053/test.log"
