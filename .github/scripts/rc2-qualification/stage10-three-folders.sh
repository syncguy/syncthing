#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
go run build.go assets
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/stage10a-bin" ./cmd/syncthing
sha256sum "$RUNNER_TEMP/stage10a-bin" | tee "$RUNNER_TEMP/stage10a/binary-sha256.txt"
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 900s python3 "$1" --binary "$2" --work "$3" --reports "$4"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage10-folders.py" "$RUNNER_TEMP/stage10a-bin" "$RUNNER_TEMP/stage10a-work" "$RUNNER_TEMP/stage10a" 2>&1 | tee "$RUNNER_TEMP/stage10a/matrix.log"
grep -Fx 'FINAL: three-folder TCP 4/4 PASS' "$RUNNER_TEMP/stage10a/matrix.log"
