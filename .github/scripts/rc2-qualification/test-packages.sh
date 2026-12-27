#!/usr/bin/env bash
# Run from the repository root.
set -e

go run build.go assets

go test -count=1 -timeout=15m ./internal/fsutil ./lib/protocol ./lib/scanner ./internal/db/sqlite ./lib/model ./lib/config ./lib/api ./lib/weakhash ./lib/versioner ./lib/osutil ./lib/fs ./lib/semaphore

go test -count=1 -v -timeout=8m -run '^TestRenameCoordination' ./lib/osutil ./lib/versioner ./lib/model
go test -race -count=3 -v -timeout=8m -run '^TestRenameCoordination' ./lib/osutil ./lib/versioner ./lib/model
