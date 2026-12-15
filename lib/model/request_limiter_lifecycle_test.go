// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"context"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/protocol"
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
