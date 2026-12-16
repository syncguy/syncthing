#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
go test -race -count=1 -timeout=2m -v ./lib/fs -run '^TestFakeFSObjectIdentity$' | tee /tmp/rolling-fs-race.txt
grep -q '^--- PASS: TestFakeFSObjectIdentity ' /tmp/rolling-fs-race.txt
