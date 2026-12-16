#!/usr/bin/env bash
# Run from repository root.
set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/r-reports" "$RUNNER_TEMP/r-bins"
# The mandatory Stage 10 O/M/R build already created the exact binaries.
for kind in original modified; do
  sha="$ORIGINAL_SHA"
  if [ "$kind" = modified ]; then sha="$GITHUB_SHA"; fi
  test "$(git -C "$RUNNER_TEMP/stage10b-$kind" rev-parse HEAD)" = "$sha"
  cp "$RUNNER_TEMP/stage10b-bins/$kind" "$RUNNER_TEMP/r-bins/$kind"
  cmp "$RUNNER_TEMP/stage10b-bins/$kind" "$RUNNER_TEMP/r-bins/$kind"
  cp "$RUNNER_TEMP/stage10b/build-$kind.log" "$RUNNER_TEMP/r-reports/build-$kind.log"
  "$RUNNER_TEMP/r-bins/$kind" --version | tee "$RUNNER_TEMP/r-reports/version-$kind.txt"
  sha256sum "$RUNNER_TEMP/r-bins/$kind" | tee -a "$RUNNER_TEMP/r-reports/binary-sha256.txt"
done
go version | tee "$RUNNER_TEMP/r-reports/go-version.txt"
python3 .github/scripts/rc2-qualification/rolling-r-identity.py
