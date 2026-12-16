#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
mkdir -p "$RUNNER_TEMP/r-active-reports" "$RUNNER_TEMP/r-active-bins"
git rev-parse HEAD | tee "$RUNNER_TEMP/r-active-reports/source.txt"
go run build.go assets
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/r-active-bins/source" ./cmd/syncthing
cp .github/scripts/rolling-r-active-off-gate.go lib/model/rolling_r_active_off_gate.go
python3 .github/scripts/rc2-qualification/instrument-active-off.py
gofmt -w lib/model/rolling_r_active_off_gate.go lib/model/rollingfinder.go lib/model/rollingcoordinator.go
test "$(git diff --name-only)" = "$(printf 'lib/model/rollingcoordinator.go\nlib/model/rollingfinder.go')"
git diff -- lib/model/rollingfinder.go lib/model/rollingcoordinator.go > "$RUNNER_TEMP/r-active-reports/instrumentation.diff"
cp lib/model/rolling_r_active_off_gate.go "$RUNNER_TEMP/r-active-reports/gate.go.txt"
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/r-active-bins/gated" ./cmd/syncthing
sha256sum "$RUNNER_TEMP/r-active-bins/"* | tee "$RUNNER_TEMP/r-active-reports/binary-sha256.txt"
