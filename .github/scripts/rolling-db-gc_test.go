// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"hash/adler32"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/internal/db"
	"github.com/syncthing/syncthing/lib/protocol"
)

func rollingDBFixture() []protocol.BlockInfo {
	r := rand.New(rand.NewSource(20261212))
	out := make([]protocol.BlockInfo, 3)
	for i := range out {
		data := make([]byte, blockSize)
		_, _ = r.Read(data)
		strong := sha256.Sum256(data)
		out[i] = protocol.BlockInfo{
			Hash: strong[:], Offset: int64(i*blockSize), Size: blockSize,
			WeakHash: adler32.Checksum(data),
		}
	}
	return out
}

func rollingDBFile(name string, seq int, blocks []protocol.BlockInfo, mode string) protocol.FileInfo {
	f := genFile(name, len(blocks), seq)
	f.Blocks = append([]protocol.BlockInfo(nil), blocks...)
	for i := range f.Blocks {
		b := &f.Blocks[i]
		switch mode {
		case "zero":
			b.WeakHash = 0
		case "conflict":
			// Even an incoming local flag must not give a remote hint authority.
			b.WeakHash = ^b.WeakHash
			b.WeakHashLocal = true
		case "verified":
			b.WeakHashLocal = true
		}
	}
	f.BlocksHash = protocol.BlocksHash(f.Blocks)
	return f
}

func rollingDBCheck(t *testing.T, sdb *DB, dev protocol.DeviceID, name string, blocks []protocol.BlockInfo, mode string) {
	t.Helper()
	f, ok, err := sdb.GetDeviceFile(folderID, dev, name)
	if err != nil || !ok {
		t.Fatalf("file %s/%s: found=%v err=%v", dev, name, ok, err)
	}
	want := rollingDBFile(name, 0, blocks, mode)
	if !bytes.Equal(f.BlocksHash, want.BlocksHash) || f.Size != want.Size || len(f.Blocks) != len(want.Blocks) {
		t.Fatalf("strong list changed for %s/%s: %+v", dev, name, f)
	}
	for i, b := range f.Blocks {
		w := want.Blocks[i]
		if !bytes.Equal(b.Hash, w.Hash) || b.Size != w.Size || b.Offset != w.Offset ||
			b.WeakHash != w.WeakHash || b.WeakHashLocal {
			t.Fatalf("block %d of %s/%s: got %+v want %+v (local flag must not persist)", i, dev, name, b, w)
		}
	}
}

func rollingDBCount(t *testing.T, sdb *DB, key []byte, lists, refs, blocks int) {
	t.Helper()
	fdb, err := sdb.getFolderDB(folderID, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		sql string
		want int
	}{
		{"SELECT count(*) FROM blocklists WHERE blocklist_hash = ?", lists},
		{"SELECT count(*) FROM files WHERE blocklist_hash = ?", refs},
		{"SELECT count(*) FROM blocks WHERE blocklist_hash = ?", blocks},
	} {
		var n int
		if err := fdb.sql.Get(&n, q.sql, key); err != nil || n != q.want {
			t.Fatalf("%s: got %d want %d err=%v", q.sql, n, q.want, err)
		}
	}
}

func rollingDBUpdate(t *testing.T, sdb *DB, dev protocol.DeviceID, f protocol.FileInfo) {
	t.Helper()
	if err := sdb.Update(folderID, dev, []protocol.FileInfo{f}); err != nil {
		t.Fatal(err)
	}
}

func rollingDBDrop(t *testing.T, sdb *DB, dev protocol.DeviceID, name string) {
	t.Helper()
	if err := sdb.DropFilesNamed(folderID, dev, []string{name}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := sdb.GetDeviceFile(folderID, dev, name); err != nil || ok {
		t.Fatalf("drop %s: found=%v err=%v", name, ok, err)
	}
}

// All workers are ready before the common release; transactions use the
// unchanged production locking. No assertion depends on winning a race.
func rollingDBConcurrent(t *testing.T, ops ...func() error) {
	t.Helper()
	var ready, done sync.WaitGroup
	ready.Add(len(ops))
	done.Add(len(ops))
	start := make(chan struct{})
	errs := make([]error, len(ops))
	for i, op := range ops {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			errs[i] = op()
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent operation %d: %v", i, err)
		}
	}
}

func TestRollingDBSharedUpdateGC(t *testing.T) {
	path := t.TempDir()
	sdb, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sdb != nil {
			if err := sdb.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	svc := sdb.Service(time.Hour).(*Service)
	// Service.periodic may legitimately skip collection if the local
	// sequence has not advanced. For the concurrent rounds invoke the
	// actual collector with the same production update lock.
	folderGC := func() error {
		fdb, err := sdb.getFolderDB(folderID, false)
		if err != nil {
			return err
		}
		fdb.updateLock.Lock()
		defer fdb.updateLock.Unlock()
		return garbageCollectBlocklistsAndBlocksLocked(context.Background(), fdb)
	}
	gc := folderGC
	local, remoteA, remoteB := protocol.LocalDeviceID, protocol.DeviceID{42}, protocol.DeviceID{43}
	bs := rollingDBFixture()
	key := protocol.BlocksHash(bs)
	update := func(dev protocol.DeviceID, name string, seq int, mode string) func() error {
		f := rollingDBFile(name, seq, bs, mode)
		return func() error { return sdb.Update(folderID, dev, []protocol.FileInfo{f}) }
	}

	rollingDBUpdate(t, sdb, remoteA, rollingDBFile("anchor-a", 1, bs, "zero"))
	rollingDBUpdate(t, sdb, remoteB, rollingDBFile("anchor-b", 1, bs, "conflict"))
	rollingDBCheck(t, sdb, remoteA, "anchor-a", bs, "conflict")
	rollingDBCount(t, sdb, key, 1, 2, 0)

	// Local verified data must win regardless of update ordering.
	rollingDBConcurrent(t, update(local, "local-a", 0, "verified"),
		update(remoteA, "anchor-a", 2, "conflict"), update(remoteB, "anchor-b", 2, "zero"), gc)
	rollingDBCount(t, sdb, key, 1, 3, len(bs))
	rollingDBCheck(t, sdb, local, "local-a", bs, "verified")
	rollingDBCheck(t, sdb, remoteA, "anchor-a", bs, "verified")
	rollingDBCheck(t, sdb, remoteB, "anchor-b", bs, "verified")

	// Repeatedly compete with real GC while a stable reference protects
	// the shared blob. A second local name exercises shared block indexing.
	for i := range 8 {
		name := fmt.Sprintf("transient-%d", i)
		rollingDBConcurrent(t, update(local, name, 0, "zero"),
			update(remoteA, "anchor-a", i+3, "conflict"),
			update(remoteB, "anchor-b", i+3, "zero"), gc)
		rollingDBCount(t, sdb, key, 1, 4, len(bs))
		rollingDBCheck(t, sdb, local, name, bs, "verified")
		rollingDBCheck(t, sdb, remoteA, "anchor-a", bs, "verified")
		rollingDBDrop(t, sdb, local, name)
		if err := gc(); err != nil {
			t.Fatal(err)
		}
		rollingDBCount(t, sdb, key, 1, 3, len(bs))
		rollingDBCheck(t, sdb, local, "local-a", bs, "verified")
	}
	t.Log("shared blocklist: 8 concurrent Update/GC rounds, correct strong and weak lists on every reference")

	// Record the maintenance watermark with a live reference, then drop
	// all references without incrementing the local file sequence.
	if err := svc.periodic(context.Background()); err != nil {
		t.Fatal(err)
	}
	fdb, err := sdb.getFolderDB(folderID, false)
	if err != nil {
		t.Fatal(err)
	}
	meta := db.NewTyped(fdb, internalMetaPrefix)
	seq, err := fdb.GetDeviceSequence(local)
	if err != nil {
		t.Fatal(err)
	}
	prev, _, err := meta.Int64(lastSuccessfulGCSeqKey)
	if err != nil || seq != prev {
		t.Fatalf("maintenance watermark: seq=%d prev=%d err=%v", seq, prev, err)
	}
	// All references must disappear before collection.
	rollingDBDrop(t, sdb, local, "local-a")
	rollingDBDrop(t, sdb, remoteA, "anchor-a")
	rollingDBDrop(t, sdb, remoteB, "anchor-b")
	rollingDBCount(t, sdb, key, 1, 0, len(bs))
	afterDrop, err := fdb.GetDeviceSequence(local)
	if err != nil || afterDrop != seq {
		t.Fatalf("drop unexpectedly advanced local sequence: before=%d after=%d err=%v", seq, afterDrop, err)
	}
	if err := svc.periodic(context.Background()); err != nil {
		t.Fatal(err)
	}
	rollingDBCount(t, sdb, key, 1, 0, len(bs))
	t.Logf("periodic skip confirmed: local sequence unchanged at %d; orphan retained", seq)
	// An ordinary local directory update advances the sequence, without
	// creating another blocklist. Periodic must now actually collect.
	rollingDBUpdate(t, sdb, local, genDir("gc-watermark", 0))
	advanced, err := fdb.GetDeviceSequence(local)
	if err != nil || advanced <= seq {
		t.Fatalf("local sequence not advanced: before=%d after=%d err=%v", seq, advanced, err)
	}
	if err := svc.periodic(context.Background()); err != nil {
		t.Fatal(err)
	}
	rollingDBCount(t, sdb, key, 0, 0, 0)
	t.Logf("periodic collection confirmed: local sequence advanced %d -> %d; orphan removed", seq, advanced)
	rollingDBUpdate(t, sdb, remoteA, rollingDBFile("recreated", 50, bs, "zero"))
	rollingDBCount(t, sdb, key, 1, 1, 0)
	rollingDBCheck(t, sdb, remoteA, "recreated", bs, "zero")

	// Drop the only reference, then let GC compete with reinsertion of
	// the same key. Regardless of whether GC or Update wins, the final
	// local verified list must be correct and reachable.
	for i := range 8 {
		dev, name := local, "recreated-local"
		if i == 0 {
			dev, name = remoteA, "recreated"
		}
		rollingDBDrop(t, sdb, dev, name)
		rollingDBConcurrent(t, update(local, "recreated-local", 0, "verified"), gc)
		rollingDBCount(t, sdb, key, 1, 1, len(bs))
		rollingDBCheck(t, sdb, local, "recreated-local", bs, "verified")
	}
	t.Log("delete/reinsert: collected zero-ref blob, recreated zero weak, 8 concurrent reinsert/GC rounds")

	// Real close/reopen and read from the persisted database.
	if err := sdb.Close(); err != nil {
		t.Fatal(err)
	}
	sdb = nil
	sdb, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	rollingDBCount(t, sdb, key, 1, 1, len(bs))
	rollingDBCheck(t, sdb, local, "recreated-local", bs, "verified")
	fdb, err = sdb.getFolderDB(folderID, false)
	if err != nil {
		t.Fatal(err)
	}
	var integrity []string
	if err := fdb.sql.Select(&integrity, "PRAGMA integrity_check"); err != nil || len(integrity) != 1 || integrity[0] != "ok" {
		t.Fatalf("integrity check: %v err=%v", integrity, err)
	}
	t.Log("reopen: shared list and block index persisted; SQLite integrity_check=ok")
}
