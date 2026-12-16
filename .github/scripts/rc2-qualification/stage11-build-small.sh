#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
git worktree add --detach "$RUNNER_TEMP/stage11-small-old" "$ORIGINAL_SHA"
(
  cd "$RUNNER_TEMP/stage11-small-old"
  test "$(git rev-parse HEAD)" = "$ORIGINAL_SHA"
  git rev-parse HEAD | tee "$RUNNER_TEMP/stage11-small/old-source.txt"
  go run build.go assets
  go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0" -o "$RUNNER_TEMP/stage11-small-bins/original" ./cmd/syncthing
)
go run build.go assets
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/stage11-small-bins/candidate" ./cmd/syncthing
for binary in "$RUNNER_TEMP/stage11-small-bins/"*; do
  "$binary" --version | tee -a "$RUNNER_TEMP/stage11-small/versions.txt"
  sha256sum "$binary" | tee -a "$RUNNER_TEMP/stage11-small/sha256.txt"
done
