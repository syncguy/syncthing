#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
go test -race -count=1 -timeout=5m -v ./lib/protocol -run '^Test(RequestCancellationRetiresAwaiting|ValidatePullBlockDescriptors|EncryptedPullBlockDescriptors)$' | tee /tmp/rolling-protocol-race.txt
grep -q '^--- PASS: TestRequestCancellationRetiresAwaiting ' /tmp/rolling-protocol-race.txt
grep -q '^--- PASS: TestValidatePullBlockDescriptors ' /tmp/rolling-protocol-race.txt
grep -q '^--- PASS: TestEncryptedPullBlockDescriptors ' /tmp/rolling-protocol-race.txt
