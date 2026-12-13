// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package fs

import (
	"errors"
	"io"
	"testing"
)

type exactRangeFile struct {
	File
	read  func([]byte, int64) (int, error)
	write func([]byte, int64) (int, error)
}

func (f exactRangeFile) ReadAt(p []byte, off int64) (int, error)  { return f.read(p, off) }
func (f exactRangeFile) WriteAt(p []byte, off int64) (int, error) { return f.write(p, off) }

func TestCopyRangeStandardExactIO(t *testing.T) {
	injected := errors.New("injected I/O error")
	for _, tc := range []struct {
		name                    string
		readN, writeN           int
		readErr, writeErr, want error
	}{
		{"full", 4, 4, nil, nil, nil},
		{"full EOF", 4, 4, io.EOF, nil, nil},
		{"short nil", 3, 4, nil, nil, io.ErrUnexpectedEOF},
		{"zero nil", 0, 4, nil, nil, io.ErrUnexpectedEOF},
		{"short EOF", 3, 4, io.EOF, nil, io.ErrUnexpectedEOF},
		{"full read error", 4, 4, injected, nil, injected},
		{"short write nil", 4, 3, nil, nil, io.ErrShortWrite},
		{"full write error", 4, 4, nil, injected, injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := exactRangeFile{read: func(p []byte, off int64) (int, error) {
				if off != 7 || len(p) != 4 {
					t.Fatalf("read offset=%d len=%d", off, len(p))
				}
				copy(p, "data")
				return tc.readN, tc.readErr
			}}
			writes := 0
			dst := exactRangeFile{write: func(p []byte, off int64) (int, error) {
				writes++
				if off != 9 || string(p) != "data" {
					t.Fatalf("write offset=%d data=%q", off, p)
				}
				return tc.writeN, tc.writeErr
			}}
			err := copyRangeStandard(src, dst, 7, 9, 4)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			wantWrites := 1
			if tc.readN != 4 || (tc.readErr != nil && !errors.Is(tc.readErr, io.EOF)) {
				wantWrites = 0
			}
			if writes != wantWrites {
				t.Fatalf("got %d writes, want %d", writes, wantWrites)
			}
		})
	}
}
