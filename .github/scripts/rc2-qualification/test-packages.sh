#!/usr/bin/env bash
# Run from the repository root.
set -e

go run build.go assets

go test -count=1 -timeout=15m ./lib/protocol ./lib/scanner ./internal/db/sqlite ./lib/model ./lib/config ./lib/api ./lib/weakhash ./lib/versioner ./lib/fs ./lib/semaphore
