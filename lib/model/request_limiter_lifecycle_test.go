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
	"net"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
	protocolmocks "github.com/syncthing/syncthing/lib/protocol/mocks"
	"github.com/syncthing/syncthing/lib/semaphore"
)

func TestRequestLimiterLifecycle(t *testing.T) {
	for _, mode := range []string{"resize", "reconnect", "add-device", "disable-enable", "default"} {
		t.Run(mode, func(t *testing.T) {
			w, _ := newDefaultCfgWrapper(t)
			change := func(kib int) {
				t.Helper()
				waiter, err := w.Modify(func(cfg *config.Configuration) {
					_, i, _ := cfg.Device(device1)
					cfg.Devices[i].MaxRequestKiB = kib
				})
				must(t, err)
				waiter.Wait()
			}
			change(2)
			m, conn := setupModelWithConnectionFromWrapper(t, w)
			defer cleanupModel(m)
			limiterFor := func(id protocol.DeviceID) *semaphore.Semaphore {
				m.mut.RLock()
				defer m.mut.RUnlock()
				return m.connRequestLimiters[id]
			}
			limiter := limiterFor(device1)
			if limiter == nil || limiter.Available() != 2048 {
				t.Fatal("initial device limit missing")
			}
			// Hold an actual response grant across the configuration or
			// connection transition, just as a blocked protocol writer can.
			res := newLimitedRequestResponse(1536, limiter, m.globalRequestLimiter)
			defer res.Close()
			assert := func(want int) {
				t.Helper()
				current := limiterFor(device1)
				if current != limiter {
					t.Fatal("device limiter identity changed with live response")
				}
				if got := current.Available(); got != want {
					t.Fatalf("available=%d, want %d with outstanding response", got, want)
				}
			}
			switch mode {
			case "resize":
				change(1)
				assert(0)
				change(3)
				assert(1536)
			case "reconnect":
				m.Closed(conn, protocol.ErrTimeout)
				assert(512)
				m.AddConnection(newFakeConnection(device1, m), protocol.Hello{})
				assert(512)
			case "add-device":
				id, err := protocol.DeviceIDFromString("AIBAEAQ-CAIBAEC-AQCAIBA-EAQCAIA-BAEAQCA-IBAEAQC-CAIBAEA-QCAIBA7")
				must(t, err)
				setDevice(t, w, config.DeviceConfiguration{DeviceID: id, MaxRequestKiB: 3})
				added := limiterFor(id)
				if added == nil || added.Available() != 3072 {
					t.Fatal("newly configured device has no configured limiter")
				}
				assert(512)
			case "disable-enable":
				change(-1)
				assert(0)
				// A disabled limiter must allow a response without waiting.
				unlimited := newLimitedRequestResponse(64, limiter)
				unlimited.Close()
				change(2)
				assert(512)
			case "default":
				change(0)
				assert(1024*defaultPullerPendingKiB - 1536)
			}
			res.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			// An exact grant of the complete configured capacity must be
			// possible after closing the last response; no residual debt.
			release, err := limiter.AcquireWithContext(ctx, 1024*defaultPullerPendingKiB+4096)
			must(t, err)
			release()
		})
	}
}

// Hold real Request responses from two connections while configuration
// changes. An unlimited or oversized response still owns its buffer.
func TestRequestLimiterOutstandingResponses(t *testing.T) {
	for _, mode := range []string{"two-connections", "disabled-device", "disabled-global", "oversized-device", "oversized-global"} {
		t.Run(mode, func(t *testing.T) {
			w, fcfg := newDefaultCfgWrapper(t)
			change := func(kib int) {
				t.Helper()
				waiter, err := w.Modify(func(cfg *config.Configuration) {
					_, i, _ := cfg.Device(device1)
					cfg.Devices[i].MaxRequestKiB = kib
				})
				must(t, err)
				waiter.Wait()
			}
			change(2)
			const name = "image"
			payload := make([]byte, 3072)
			writeFile(t, fcfg.Filesystem(), name, payload)
			m, conn := setupModelWithConnectionFromWrapper(t, w)
			defer cleanupModel(m)
			other := newFakeConnection(device1, m)
			m.AddConnection(other, protocol.Hello{})
			m.mut.RLock()
			limiter := m.connRequestLimiters[device1]
			m.mut.RUnlock()
			global := m.globalRequestLimiter
			globalCapacity := global.Available()
			request := func(c protocol.Connection, size int) protocol.RequestResponse {
				t.Helper()
				hash := sha256.Sum256(payload[:size])
				res, err := m.Request(c, &protocol.Request{Folder: "default", Name: name, Size: size, Hash: hash[:]})
				must(t, err)
				if len(res.Data()) != size {
					res.Close()
					t.Fatal("incorrect response size")
				}
				t.Cleanup(res.Close)
				return res
			}
			assert := func(device, total int) {
				t.Helper()
				if got := limiter.Available(); got != device {
					t.Errorf("device available=%d, want %d", got, device)
				}
				if got := global.Available(); got != total {
					t.Errorf("global available=%d, want %d", got, total)
				}
			}
			switch mode {
			case "two-connections":
				first := request(conn, 768)
				second := request(other, 768)
				assert(512, globalCapacity-1536)
				m.Closed(conn, protocol.ErrTimeout)
				m.Closed(other, protocol.ErrTimeout)
				reconnected := newFakeConnection(device1, m)
				m.AddConnection(reconnected, protocol.Hello{})
				third := request(reconnected, 512)
				assert(0, globalCapacity-2048)
				first.Close()
				second.Close()
				third.Close()
			case "disabled-device":
				change(-1)
				first := request(conn, 768)
				second := request(other, 768)
				change(2)
				assert(512, globalCapacity-1536)
				first.Close()
				second.Close()
			case "disabled-global":
				globalCapacity = 8192
				global.SetCapacity(0)
				first := request(conn, 768)
				second := request(other, 768)
				global.SetCapacity(8192)
				assert(512, 6656)
				first.Close()
				second.Close()
			case "oversized-device":
				change(1)
				first := request(conn, 3072)
				change(4)
				assert(1024, globalCapacity-3072)
				first.Close()
			case "oversized-global":
				globalCapacity = 8192
				change(4)
				global.SetCapacity(1024)
				first := request(other, 3072)
				global.SetCapacity(8192)
				assert(1024, 5120)
				first.Close()
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			release, err := (semaphore.MultiSemaphore{limiter, global}).AcquireWithContext(ctx, globalCapacity)
			must(t, err)
			release()
			wantDevice := 2048
			if mode == "oversized-device" || mode == "oversized-global" {
				wantDevice = 4096
			}
			assert(wantDevice, globalCapacity)
		})
	}
}

// Use real BEP transport on two TCP sockets, forwarding only Request to the
// production model. Hold the responses before handing them to the protocol
// writer, then exercise its normal and disconnected send paths.
type limiterTCPModel struct {
	protocol.Model
	request func(protocol.Connection, *protocol.Request) (protocol.RequestResponse, error)
}

func (m limiterTCPModel) ClusterConfig(protocol.Connection, *protocol.ClusterConfig) error {
	return nil
}

func (m limiterTCPModel) Closed(protocol.Connection, error) {}

func (m limiterTCPModel) Request(c protocol.Connection, req *protocol.Request) (protocol.RequestResponse, error) {
	return m.request(c, req)
}

type limiterTCPResponse struct {
	protocol.RequestResponse
	released chan struct{}
}

func (r limiterTCPResponse) Close() {
	r.RequestResponse.Close()
	close(r.released)
}

func TestRequestLimiterTCPResponses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	w, fcfg := newDefaultCfgWrapper(t)
	waiter, err := w.Modify(func(cfg *config.Configuration) {
		_, i, _ := cfg.Device(device1)
		cfg.Devices[i].MaxRequestKiB = 2
	})
	must(t, err)
	waiter.Wait()
	const name = "image"
	payload := bytes.Repeat([]byte{42}, 768)
	hash := sha256.Sum256(payload)
	writeFile(t, fcfg.Filesystem(), name, payload)
	m := setupModel(t, w)
	defer cleanupModel(m)
	m.mut.RLock()
	limiter := m.connRequestLimiters[device1]
	m.mut.RUnlock()
	global := m.globalRequestLimiter
	capacity := global.Available()

	type result struct {
		data []byte
		err  error
	}
	type pair struct {
		socket   net.Conn
		server   protocol.Connection
		ready    chan struct{}
		gate     chan struct{}
		released chan struct{}
		done     chan result
	}
	wait := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s", what)
		}
	}
	start := func(id string) pair {
		t.Helper()
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		must(t, err)
		defer listener.Close()
		clientSocket, err := (&net.Dialer{}).DialContext(ctx, "tcp4", listener.Addr().String())
		must(t, err)
		t.Cleanup(func() { clientSocket.Close() })
		serverSocket, err := listener.Accept()
		must(t, err)
		t.Cleanup(func() { serverSocket.Close() })
		p := pair{
			socket:   clientSocket,
			ready:    make(chan struct{}),
			gate:     make(chan struct{}),
			released: make(chan struct{}),
			done:     make(chan result, 1),
		}
		serverModel := limiterTCPModel{
			request: func(c protocol.Connection, req *protocol.Request) (protocol.RequestResponse, error) {
				res, err := m.Request(c, req)
				if err != nil {
					return nil, err
				}
				close(p.ready)
				select {
				case <-p.gate:
				case <-ctx.Done():
				}
				return limiterTCPResponse{RequestResponse: res, released: p.released}, nil
			},
		}
		serverInfo := new(protocolmocks.ConnectionInfo)
		serverInfo.ConnectionIDReturns(id + "-server")
		clientInfo := new(protocolmocks.ConnectionInfo)
		clientInfo.ConnectionIDReturns(id + "-client")
		p.server = protocol.NewConnection(device1, serverSocket, serverSocket, serverSocket, serverModel, serverInfo, protocol.CompressionNever, protocol.NewKeyGenerator())
		client := protocol.NewConnection(myID, clientSocket, clientSocket, clientSocket, limiterTCPModel{}, clientInfo, protocol.CompressionNever, protocol.NewKeyGenerator())
		p.server.Start()
		client.Start()
		p.server.ClusterConfig(&protocol.ClusterConfig{}, nil)
		client.ClusterConfig(&protocol.ClusterConfig{}, nil)
		go func() {
			data, err := client.Request(ctx, &protocol.Request{Folder: "default", Name: name, Size: len(payload), Hash: hash[:]})
			p.done <- result{data, err}
		}()
		return p
	}
	first := start("first")
	second := start("second")
	wait(first.ready, "first response")
	wait(second.ready, "second response")
	if limiter.Available() != 512 || global.Available() != capacity-1536 {
		t.Fatal("two TCP responses did not share the device and global limits")
	}
	waiter, err = w.Modify(func(cfg *config.Configuration) {
		_, i, _ := cfg.Device(device1)
		cfg.Devices[i].MaxRequestKiB = 1
	})
	must(t, err)
	waiter.Wait()
	if limiter.Available() != 0 {
		t.Fatal("resize lost outstanding TCP response debt")
	}
	must(t, first.socket.Close())
	wait(first.server.Closed(), "TCP disconnect")
	close(first.gate)
	wait(first.released, "disconnected response release")
	if limiter.Available() != 256 || global.Available() != capacity-768 {
		t.Fatal("disconnect did not release exactly one response")
	}
	select {
	case got := <-first.done:
		if got.err == nil {
			t.Fatal("disconnected request unexpectedly succeeded")
		}
	case <-ctx.Done():
		t.Fatal("disconnected request did not return")
	}
	close(second.gate)
	wait(second.released, "successful response release")
	select {
	case got := <-second.done:
		must(t, got.err)
		if !bytes.Equal(got.data, payload) {
			t.Fatal("incorrect TCP response payload")
		}
	case <-ctx.Done():
		t.Fatal("second request did not return")
	}
	if limiter.Available() != 1024 || global.Available() != capacity {
		t.Fatal("response accounting debt leaked")
	}
	must(t, second.socket.Close())
	wait(second.server.Closed(), "second TCP disconnect")
}
