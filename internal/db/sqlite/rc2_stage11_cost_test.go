// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// Isolate the extra KV transaction pair from an identical sequence of
// index updates. The WAL extent and checkpoint frame count are not a
// measurement of physical disk writes or fsync latency.
func TestRC2Stage11KVCost(t *testing.T) {
	const count = 64
	for _, journal := range []bool{false, true} {
		t.Run(fmt.Sprintf("intent=%t", journal), func(t *testing.T) {
			d, err := Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			makeFile := func(i int) protocol.FileInfo {
				h := sha256.Sum256([]byte(fmt.Sprintf("stage11-%d", i)))
				blocks := []protocol.BlockInfo{{Size: 4096, Hash: h[:]}}
				return protocol.FileInfo{Name: fmt.Sprintf("file-%d", i), Size: 4096,
					RawBlockSize: protocol.MinBlockSize, Version: protocol.Vector{}.Update(1),
					Blocks: blocks, BlocksHash: protocol.BlocksHash(blocks)}
			}
			const folder = "stage11-cost"
			check(d.Update(folder, protocol.LocalDeviceID, []protocol.FileInfo{makeFile(-1)}))
			f, err := d.getFolderDB(folder, false)
			check(err)
			checkpoint := func(base *baseDB, mode string) (busy, frames, done int) {
				t.Helper()
				check(base.sql.QueryRow("PRAGMA wal_checkpoint(" + mode + ")").Scan(&busy, &frames, &done))
				if busy != 0 {
					t.Fatal("unexpected busy checkpoint")
				}
				return
			}
			walSize := func(base *baseDB) int64 {
				t.Helper()
				st, err := os.Stat(base.path + "-wal")
				if os.IsNotExist(err) {
					return 0
				}
				check(err)
				return st.Size()
			}
			checkpoint(d.baseDB, "TRUNCATE")
			checkpoint(f.baseDB, "TRUNCATE")
			var samples []int64
			var kvNS, updateNS, payloadBytes int64
			for i := 0; i < count; i++ {
				file := makeFile(i)
				key := "rh-install/v1/stage11/" + file.Name
				payload, err := json.Marshal(struct {
					Target   protocol.FileInfo
					Basis    protocol.FileInfo
					HasBasis bool
					Temp     string
				}{Target: file, Temp: ".syncthing." + file.Name + ".tmp"})
				check(err)
				payloadBytes += int64(len(payload))
				start := time.Now()
				if journal {
					begin := time.Now()
					check(d.PutKV(key, payload))
					kvNS += time.Since(begin).Nanoseconds()
				}
				begin := time.Now()
				check(d.Update(folder, protocol.LocalDeviceID, []protocol.FileInfo{file}))
				updateNS += time.Since(begin).Nanoseconds()
				if journal {
					begin := time.Now()
					check(d.DeleteKV(key))
					kvNS += time.Since(begin).Nanoseconds()
				}
				samples = append(samples, time.Since(start).Nanoseconds())
			}
			mainBytes, folderBytes := walSize(d.baseDB), walSize(f.baseDB)
			_, mainFrames, mainDone := checkpoint(d.baseDB, "PASSIVE")
			_, folderFrames, folderDone := checkpoint(f.baseDB, "PASSIVE")
			var total int64
			for _, sample := range samples {
				total += sample
			}
			slices.Sort(samples)
			for i := 0; i < count; i++ {
				actual, ok, err := d.GetDeviceFile(folder, protocol.LocalDeviceID, makeFile(i).Name)
				check(err)
				if !ok || actual.Size != 4096 || len(actual.Blocks) != 1 {
					t.Fatal("missing index update")
				}
			}
			entries, errFn := d.PrefixKV("rh-install/v1/stage11/")
			for range entries {
				t.Fatal("unretired KV")
			}
			check(errFn())
			t.Logf("KV_COST intent=%t files=%d payloadBytes=%d elapsedNS=%d p95NS=%d kvNS=%d updateNS=%d mainWalBytes=%d folderWalBytes=%d mainFrames=%d folderFrames=%d mainCheckpointed=%d folderCheckpointed=%d",
				journal, count, payloadBytes, total, samples[(95*count+99)/100-1], kvNS, updateNS, mainBytes, folderBytes, mainFrames, folderFrames, mainDone, folderDone)
		})
	}
}
