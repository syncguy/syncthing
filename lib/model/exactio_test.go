// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"errors"
	"io"
	"testing"
)

type exactIOFault struct {
	n   int
	err error
}

func (f exactIOFault) ReadAt(_ []byte, _ int64) (int, error)  { return f.n, f.err }
func (f exactIOFault) WriteAt(_ []byte, _ int64) (int, error) { return f.n, f.err }
func TestExactIO(t *testing.T) {
	injected := errors.New("injected I/O error")
	for _, tc := range []struct {
		name                     string
		n                        int
		err, readWant, writeWant error
	}{
		{"full", 4, nil, nil, nil},
		{"full EOF", 4, io.EOF, nil, io.EOF},
		{"short nil", 3, nil, io.ErrUnexpectedEOF, io.ErrShortWrite},
		{"zero nil", 0, nil, io.ErrUnexpectedEOF, io.ErrShortWrite},
		{"short EOF", 3, io.EOF, io.ErrUnexpectedEOF, io.EOF},
		{"full error", 4, injected, injected, injected},
		{"short error", 3, injected, injected, injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := exactIOFault{tc.n, tc.err}
			b := make([]byte, 4)
			if err := readExactAt(f, b, 0); !errors.Is(err, tc.readWant) {
				t.Fatalf("read: got %v, want %v", err, tc.readWant)
			}
			if err := writeExactAt(f, b, 0); !errors.Is(err, tc.writeWant) {
				t.Fatalf("write: got %v, want %v", err, tc.writeWant)
			}
		})
	}
}
