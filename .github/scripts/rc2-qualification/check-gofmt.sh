#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
go test -count=1 -v ./meta -run '^TestCheckGoFmt$' | tee /tmp/rolling-gofmt.txt
grep -q '^--- PASS: TestCheckGoFmt ' /tmp/rolling-gofmt.txt
