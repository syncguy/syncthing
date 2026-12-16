#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/audit053-package"
python .github/scripts/rc2-audit053-package.py --root "$GITHUB_WORKSPACE" --reports "$RUNNER_TEMP/audit053-package" | tee "$RUNNER_TEMP/audit053-package/test.log"
