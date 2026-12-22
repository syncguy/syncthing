#!/usr/bin/env bash
# Exact RC2 -> RC4 -> RC2 local rollback on one synthetic home and index.
set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
RC2_SHA=e468bbc34038a433c215af56e974a3b1c2acd7e2
mkdir -p "$RUNNER_TEMP/stage10a/rc4-rollback"
git worktree add --detach "$RUNNER_TEMP/stage10a-rc2-src" "$RC2_SHA"
(
  cd "$RUNNER_TEMP/stage10a-rc2-src"
  test "$(git rev-parse HEAD)" = "$RC2_SHA"
  go run build.go assets
  go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/stage10a-rc2-bin" ./cmd/syncthing
)
test -x "$RUNNER_TEMP/stage10a-rc2-bin"
test -x "$RUNNER_TEMP/stage10a-bin"
sha256sum "$RUNNER_TEMP/stage10a-rc2-bin" "$RUNNER_TEMP/stage10a-bin" | tee "$RUNNER_TEMP/stage10a/rc4-rollback/binaries.sha256"
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 600s python3 "$1" --original "$2" --modified "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage10-rc4-rollback.py" "$RUNNER_TEMP/stage10a-rc2-bin" "$RUNNER_TEMP/stage10a-bin" "$RUNNER_TEMP/stage10a-rc4-rollback-work" "$RUNNER_TEMP/stage10a/rc4-rollback" 2>&1 | tee "$RUNNER_TEMP/stage10a/rc4-rollback/matrix.log"
grep -Fx 'FINAL: RC2 RC4 RC2 rollback PASS' "$RUNNER_TEMP/stage10a/rc4-rollback/matrix.log"
