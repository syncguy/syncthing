#!/usr/bin/env bash
# Run from the repository root.
set -e

go install github.com/bufbuild/buf/cmd/buf@v1.61.0
"$(go env GOPATH)/bin/buf" generate
git diff --stat -- internal/gen
git diff --exit-code -- internal/gen
test -z "$(git status --porcelain -- internal/gen)"
sha256sum internal/gen/bep/bep.pb.go
base64 -w 4096 internal/gen/bep/bep.pb.go | sed 's/^/ADLER_PROTO:/'
