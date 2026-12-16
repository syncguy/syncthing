#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/stage10b" "$RUNNER_TEMP/stage10b-bins"
git worktree add --detach "$RUNNER_TEMP/stage10b-original" "$ORIGINAL_SHA"
git worktree add --detach "$RUNNER_TEMP/stage10b-historical" "$HISTORICAL_SHA"
git worktree add --detach "$RUNNER_TEMP/stage10b-modified" "$GITHUB_SHA"
go version | tee "$RUNNER_TEMP/stage10b/go-version.txt"
for kind in original historical modified; do
  case "$kind" in
    original) sha="$ORIGINAL_SHA"; version=v2.2.0 ;;
    historical) sha="$HISTORICAL_SHA"; version=v2.2.0-rh ;;
    modified) sha="$GITHUB_SHA"; version=v2.2.0-rh ;;
  esac
  (
    cd "$RUNNER_TEMP/stage10b-$kind"
    test "$(git rev-parse HEAD)" = "$sha"
    go run build.go assets
    go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=$version" -o "$RUNNER_TEMP/stage10b-bins/$kind" ./cmd/syncthing
  ) 2>&1 | tee "$RUNNER_TEMP/stage10b/build-$kind.log"
  "$RUNNER_TEMP/stage10b-bins/$kind" --version | tee "$RUNNER_TEMP/stage10b/version-$kind.txt"
  sha256sum "$RUNNER_TEMP/stage10b-bins/$kind" | tee -a "$RUNNER_TEMP/stage10b/binary-sha256.txt"
done
python3 .github/scripts/rc2-qualification/write-compat-identity.py
