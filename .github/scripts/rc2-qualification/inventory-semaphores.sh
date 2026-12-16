#!/usr/bin/env bash
# Run from the repository root.
set -e
set -o pipefail

set -o pipefail
git grep -nE 'semaphore\.|\.(Take|Give|TakeWithContext|AcquireWithContext|AcquireFullWithContext|SetCapacity)\(' -- '*.go' ':!vendor/**' ':!**/*_test.go' ':!lib/semaphore/**'
