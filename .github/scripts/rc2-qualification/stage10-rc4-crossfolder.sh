#!/usr/bin/env bash
# Run from the repository root after stage10-three-folders.sh built the exact binary.
set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
test -x "$RUNNER_TEMP/stage10a-bin"
mkdir -p "$RUNNER_TEMP/stage10a/rc4"
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 900s python3 "$1" --binary "$2" --work "$3" --reports "$4"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage10-rc4-crossfolder.py" "$RUNNER_TEMP/stage10a-bin" "$RUNNER_TEMP/stage10a-rc4-work" "$RUNNER_TEMP/stage10a/rc4" 2>&1 | tee "$RUNNER_TEMP/stage10a/rc4-matrix.log"
grep -Fx 'FINAL: RC4 cross-folder actual copy 5/5 PASS' "$RUNNER_TEMP/stage10a/rc4-matrix.log"
