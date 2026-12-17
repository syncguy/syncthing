#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
python3 .github/scripts/rc2-stage10-off-boundaries.py --instrument
gofmt -w lib/model/rc2_stage10_off_gate.go lib/model/rollingtarget.go lib/model/folder_sendrecv.go lib/model/sharedpullerstate.go lib/model/rollingpipeline.go lib/protocol/protocol.go lib/protocol/rc2_stage10_tcp_gate.go
git diff -- lib/model/rollingtarget.go lib/model/folder_sendrecv.go lib/model/sharedpullerstate.go lib/model/rollingpipeline.go lib/protocol/protocol.go > "$RUNNER_TEMP/r-active-reports/ownership-instrumentation.diff"
cp lib/model/rc2_stage10_off_gate.go "$RUNNER_TEMP/r-active-reports/ownership-gate.go.txt"
cp lib/protocol/rc2_stage10_tcp_gate.go "$RUNNER_TEMP/r-active-reports/tcp-gate.go.txt"
go build -p 2 -trimpath -ldflags "-X github.com/syncthing/syncthing/lib/build.Version=v2.2.0-rh" -o "$RUNNER_TEMP/r-active-bins/ownership-gated" ./cmd/syncthing
sha256sum "$RUNNER_TEMP/r-active-bins/ownership-gated" | tee -a "$RUNNER_TEMP/r-active-reports/binary-sha256.txt"
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 850s python3 "$1" --source "$2" --gated "$3" --work "$4" --reports "$5"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-stage10-off-boundaries.py" "$RUNNER_TEMP/r-active-bins/source" "$RUNNER_TEMP/r-active-bins/ownership-gated" "$RUNNER_TEMP/r-active-ownership-work" "$RUNNER_TEMP/r-active-reports/ownership" 2>&1 | tee "$RUNNER_TEMP/r-active-reports/ownership-matrix.log"
grep -Fx 'FINAL: ownership boundaries and ready competitor 6/6 PASS' "$RUNNER_TEMP/r-active-reports/ownership-matrix.log"
grep -Fx 'FINAL: independent held TCP sources 2/2 PASS' "$RUNNER_TEMP/r-active-reports/ownership-matrix.log"
