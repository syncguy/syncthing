#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/audit052-rest"
git rev-parse HEAD | tee "$RUNNER_TEMP/audit052-rest/source.txt"
go version | tee "$RUNNER_TEMP/audit052-rest/go-version.txt"
cp "$RUNNER_TEMP/d3-syncthing" "$RUNNER_TEMP/audit052-syncthing"
cmp "$RUNNER_TEMP/d3-syncthing" "$RUNNER_TEMP/audit052-syncthing"
sha256sum "$RUNNER_TEMP/audit052-syncthing" | tee "$RUNNER_TEMP/audit052-rest/binary-sha256.txt"
