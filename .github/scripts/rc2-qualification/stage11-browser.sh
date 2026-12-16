#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
"$RUNNER_TEMP/stage11-pw/bin/python" .github/scripts/rc2-stage11-browser.py --candidate "$RUNNER_TEMP/stage11-browser-bins/candidate" --original "$RUNNER_TEMP/stage11-browser-bins/original" --assets "$GITHUB_WORKSPACE/gui" --work "$RUNNER_TEMP/stage11-browser-work" --reports "$RUNNER_TEMP/stage11-browser" 2>&1 | tee "$RUNNER_TEMP/stage11-browser/browser.log"
grep -Fx 'FINAL: real GUI 34/34 PASS' "$RUNNER_TEMP/stage11-browser/browser.log"
grep -Fx 'FINAL: actual threshold forms 4/4 PASS' "$RUNNER_TEMP/stage11-browser/browser.log"
