// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/fs"
	"github.com/syncthing/syncthing/lib/protocol"
	protocolmocks "github.com/syncthing/syncthing/lib/protocol/mocks"
)

type stage10IOTrace struct {
	readBytes int64
	readCalls int
	writes    []int64
}

type stage10TraceFS struct {
	fs.Filesystem
	name  string
	trace *stage10IOTrace
}

func (f stage10TraceFS) Open(name string) (fs.File, error) {
	fd, err := f.Filesystem.Open(name)
	if err != nil || name != f.name {
		return fd, err
	}
	return &stage10TraceFile{File: fd, trace: f.trace}, nil
}

type stage10TraceFile struct {
	fs.File
	trace *stage10IOTrace
}

func (f *stage10TraceFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.trace.readBytes += int64(n)
	f.trace.readCalls++
	return n, err
}

func (f *stage10TraceFile) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	if n == len(p) && err == nil {
		f.trace.writes = append(f.trace.writes, off)
	}
	return n, err
}

func TestRC2Stage10FinderMeasuredIO(t *testing.T) {
	f, state := rollingDeadlineFixture(t)
	const w = protocol.MinBlockSize
	trace := &stage10IOTrace{}
	dst, err := state.tempFile()
	must(t, err)
	dst.fd = &stage10TraceFile{File: dst.fd, trace: trace}
	src := stage10TraceFS{Filesystem: f.Filesystem(), name: state.curFile.Name, trace: trace}

	// Nonzero target positions only. Two different failures must return
	// their exact positions to the network, not an index into this suffix.
	pending := slices.Clone(state.blocks[1:7])
	pending[2].WeakHash = 0
	pending[4].WeakHash = pending[5].WeakHash
	remaining := f.copyShiftedBlocks(t.Context(), state, pending, src)
	if state.failed() != nil {
		t.Fatal(state.failed())
	}
	wantWrites := []int64{w, 2 * w, 4 * w, 6 * w}
	if !slices.Equal(trace.writes, wantWrites) {
		t.Fatalf("actual WriteAt positions %v, want %v", trace.writes, wantWrites)
	}
	wantReads := state.curFile.Size + 5*w
	if trace.readBytes != wantReads {
		t.Fatalf("actual source bytes=%d want=%d, calls=%d", trace.readBytes, wantReads, trace.readCalls)
	}
	if len(remaining) != 2 || remaining[0].Offset != 3*w || remaining[1].Offset != 5*w {
		t.Fatalf("wrong remainder: %+v", remaining)
	}
	fd, err := f.Filesystem().Open(state.tempName)
	must(t, err)
	defer fd.Close()
	for _, pos := range wantWrites {
		buf := make([]byte, w)
		n, err := fd.ReadAt(buf, pos)
		must(t, err)
		strong := sha256.Sum256(buf)
		if n != len(buf) || !bytes.Equal(strong[:], state.file.Blocks[pos/w].Hash) {
			t.Fatalf("incorrect copied bytes at offset %d", pos)
		}
	}
	pulls := make(chan pullBlockState, len(remaining))
	for _, b := range remaining {
		if !dispatchPull(t.Context(), state.sharedPullerState, b, pulls) {
			t.Fatal("network ticket not dispatched")
		}
	}
	// Send these actual tickets over TCP using the production protocol and
	// server-side model.Request. The source is a separate file/model;
	// its reads must not contaminate the independently measured Finder I/O.
	basis, err := f.Filesystem().Open(state.curFile.Name)
	must(t, err)
	oldData, err := io.ReadAll(basis)
	must(t, err)
	must(t, basis.Close())
	cfg, folder := newDefaultCfgWrapper(t)
	writeFile(t, folder.Filesystem(), state.file.Name, oldData[5:])
	serverModel := setupModel(t, cfg)
	defer cleanupModel(serverModel)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	must(t, err)
	defer listener.Close()
	clientSocket, err := (&net.Dialer{}).DialContext(ctx, "tcp4", listener.Addr().String())
	must(t, err)
	defer clientSocket.Close()
	serverSocket, err := listener.Accept()
	must(t, err)
	defer serverSocket.Close()
	requests := make(chan int64, len(remaining))
	serverInfo := new(protocolmocks.ConnectionInfo)
	serverInfo.ConnectionIDReturns("stage10-source")
	clientInfo := new(protocolmocks.ConnectionInfo)
	clientInfo.ConnectionIDReturns("stage10-receiver")
	server := protocol.NewConnection(device1, serverSocket, serverSocket, serverSocket, limiterTCPModel{
		request: func(conn protocol.Connection, req *protocol.Request) (protocol.RequestResponse, error) {
			requests <- req.Offset
			return serverModel.Request(conn, req)
		},
	}, serverInfo, protocol.CompressionNever, protocol.NewKeyGenerator())
	client := protocol.NewConnection(myID, clientSocket, clientSocket, clientSocket, limiterTCPModel{}, clientInfo, protocol.CompressionNever, protocol.NewKeyGenerator())
	server.Start()
	client.Start()
	server.ClusterConfig(&protocol.ClusterConfig{}, nil)
	client.ClusterConfig(&protocol.ClusterConfig{}, nil)
	var actualRequests []int64
	for _, pos := range []int64{3 * w, 5 * w} {
		ticket := <-pulls
		if ticket.block.Offset != pos || ticket.index != int(pos/w) || !state.beginTicket(ticket) {
			t.Fatalf("wrong network position: index=%d offset=%d", ticket.index, ticket.block.Offset)
		}
		b := ticket.block
		data, err := client.Request(ctx, &protocol.Request{Folder: folder.ID, Name: state.file.Name, Offset: b.Offset, Size: b.Size, Hash: b.Hash})
		must(t, err)
		must(t, f.verifyBuffer(data, b))
		n, err := dst.WriteAt(data, b.Offset)
		must(t, err)
		if n != len(data) {
			t.Fatal("short network write")
		}
		if state.completeTicket(ctx, ticket, state.verifiedPullResult(b, data)) {
			t.Fatal("premature finisher")
		}
		select {
		case offset := <-requests:
			if offset != pos {
				t.Fatalf("actual BEP request offset=%d want=%d", offset, pos)
			}
			actualRequests = append(actualRequests, offset)
		case <-ctx.Done():
			t.Fatal("missing actual BEP request")
		}
	}
	if state.failed() != nil || !slices.Equal(trace.writes, append(wantWrites, 3*w, 5*w)) {
		t.Fatalf("network writes did not preserve target positions: %v, %v", trace.writes, state.failed())
	}
	for _, pos := range actualRequests {
		buf := make([]byte, w)
		n, err := fd.ReadAt(buf, pos)
		must(t, err)
		h := sha256.Sum256(buf)
		if n != w || !bytes.Equal(h[:], state.file.Blocks[pos/w].Hash) {
			t.Fatalf("incorrect network bytes at %d", pos)
		}
	}
	state.mut.RLock()
	owners, debt := state.netOwners, state.netBytes
	state.mut.RUnlock()
	if owners != 0 || debt != 0 {
		t.Fatalf("network debt: %d owners, %d bytes", owners, debt)
	}
	must(t, clientSocket.Close())
	select {
	case <-server.Closed():
	case <-ctx.Done():
		t.Fatal("server did not observe TCP close")
	}
	t.Logf("measured Finder bytes=%d read calls=%d actual writes=%v actual BEP request offsets=%v", trace.readBytes, trace.readCalls, trace.writes, actualRequests)
}
