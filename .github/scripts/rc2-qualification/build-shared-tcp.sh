#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/d3-directory"
git rev-parse HEAD | tee "$RUNNER_TEMP/d3-directory/source.txt"
go version | tee "$RUNNER_TEMP/d3-directory/go-version.txt"
go run build.go assets
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/d3-syncthing" ./cmd/syncthing
sha256sum "$RUNNER_TEMP/d3-syncthing" | tee "$RUNNER_TEMP/d3-directory/binary-sha256.txt"
