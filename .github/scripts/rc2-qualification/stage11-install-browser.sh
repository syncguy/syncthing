#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
python3 -m venv "$RUNNER_TEMP/stage11-pw"
"$RUNNER_TEMP/stage11-pw/bin/pip" install playwright==1.56.0
"$RUNNER_TEMP/stage11-pw/bin/python" -m playwright install chromium
"$RUNNER_TEMP/stage11-pw/bin/pip" freeze | tee "$RUNNER_TEMP/stage11-browser/python-packages.txt"
