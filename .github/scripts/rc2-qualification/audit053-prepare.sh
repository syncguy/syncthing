#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/audit053"
git rev-parse HEAD | tee "$RUNNER_TEMP/audit053/source.txt"
python3 .github/scripts/rc2-audit053-diagnostics.py | tee "$RUNNER_TEMP/audit053/diagnostics.log"
cp "$RUNNER_TEMP/d3-syncthing" "$RUNNER_TEMP/audit053-syncthing"
cmp "$RUNNER_TEMP/d3-syncthing" "$RUNNER_TEMP/audit053-syncthing"
sha256sum "$RUNNER_TEMP/audit053-syncthing" | tee "$RUNNER_TEMP/audit053/binary-sha256.txt"
