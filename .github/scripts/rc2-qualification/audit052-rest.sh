#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 420s python3 "$1" --binary "$2" --work "$3" --reports "$4"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-audit052-rest.py" "$RUNNER_TEMP/audit052-syncthing" "$RUNNER_TEMP/audit052-rest-work" "$RUNNER_TEMP/audit052-rest" 2>&1 | tee "$RUNNER_TEMP/audit052-rest/test.log"
grep -Fx 'FINAL: Audit052REST PASS' "$RUNNER_TEMP/audit052-rest/test.log"
