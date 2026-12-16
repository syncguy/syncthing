#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/stage11-browser" "$RUNNER_TEMP/stage11-browser-bins"
git rev-parse HEAD | tee "$RUNNER_TEMP/stage11-browser/source.txt"
go version | tee "$RUNNER_TEMP/stage11-browser/go-version.txt"
git worktree add --detach "$RUNNER_TEMP/stage11-browser-old" "$ORIGINAL_SHA"
go run build.go assets
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/stage11-browser-bins/candidate" ./cmd/syncthing
(
  cd "$RUNNER_TEMP/stage11-browser-old"
  test "$(git rev-parse HEAD)" = "$ORIGINAL_SHA"
  git rev-parse HEAD | tee "$RUNNER_TEMP/stage11-browser/old-source.txt"
  go run build.go assets
  go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0" -o "$RUNNER_TEMP/stage11-browser-bins/original" ./cmd/syncthing
)
for binary in "$RUNNER_TEMP/stage11-browser-bins/"*; do
  "$binary" --version | tee -a "$RUNNER_TEMP/stage11-browser/versions.txt"
  sha256sum "$binary" | tee -a "$RUNNER_TEMP/stage11-browser/sha256.txt"
done
