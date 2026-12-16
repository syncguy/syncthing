#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -euo pipefail
mode="${1:?Expected d3 or audit}"
threshold="${2:?Expected 0 or 1}"
case "$threshold" in 0|1) ;; *) echo "Invalid threshold: $threshold" >&2; exit 2 ;; esac
audit_args=()
case "$mode" in
  d3) case_tag="d3-directory-$threshold" ;;
  audit) case_tag="audit048-directory-$threshold"; audit_args=(--audit-same-content) ;;
  *) echo "Invalid mode: $mode" >&2; exit 2 ;;
esac
mkdir -p "$RUNNER_TEMP/${case_tag}"
cp "$RUNNER_TEMP/d3-directory/"{source,go-version,binary-sha256}.txt "$RUNNER_TEMP/${case_tag}/"
sudo unshare --net -- bash -c '
  set -eu
  ip link set lo up
  exec runuser -u "$SUDO_USER" -- timeout --signal=TERM --kill-after=15s 420s python3 "$1" --binary "$2" --work "$3" --reports "$4" --threshold "$5" "${@:6}"
' bash "$GITHUB_WORKSPACE/.github/scripts/rc2-d3-directory.py" "$RUNNER_TEMP/d3-syncthing" "$RUNNER_TEMP/${case_tag}-work" "$RUNNER_TEMP/${case_tag}" "$threshold" "${audit_args[@]}" 2>&1 | tee "$RUNNER_TEMP/${case_tag}/test.log"
grep -Fx 'FINAL: TestPullDirectoryToFileIntent PASS' "$RUNNER_TEMP/${case_tag}/test.log"
