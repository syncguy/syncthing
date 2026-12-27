// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

//go:build windows

package fs

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestAudit136MetadataConfinement(t *testing.T) {
	base := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// A junction requires no special symlink privilege.
	alias := filepath.Join(base, "alias")
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", alias, outside).CombinedOutput(); err != nil {
		t.Fatalf("create junction: %v: %s", err, out)
	}
	t.Cleanup(func() {
		if err := os.Remove(alias); err != nil {
			t.Error(err)
		}
	})
	f := newBasicFilesystem(base)
	for _, name := range []string{"alias", filepath.Join("alias", "file")} {
		if fd, err := f.OpenFile(name, OptMetadata|OptFollow|OptReadOnly, 0); err == nil {
			fd.Close()
			t.Errorf("unconfined metadata probe succeeded: %s", name)
		}
	}
	if _, err := f.Usage("alias"); err == nil {
		t.Error("usage accepted a forbidden junction")
	}
	allowed := newBasicFilesystem(base, &OptionJunctionsAsDirs{})
	fd, err := allowed.OpenFile(filepath.Join("alias", "file"), OptMetadata|OptFollow|OptReadOnly, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	if _, err := allowed.Usage("alias"); err != nil {
		t.Fatal(err)
	}
}

func TestAudit136NativeMount(t *testing.T) {
	base, mount, direct := os.Getenv("ST_RC5_NATIVE_SOURCE"), os.Getenv("ST_AUDIT136_MOUNT"), os.Getenv("ST_RC5_NATIVE_ARCHIVE")
	if base == "" || mount == "" || direct == "" {
		t.Skip("native two-volume workflow only")
	}
	if err := os.WriteFile(filepath.Join(direct, "mount-probe"), []byte("native mount"), 0o600); err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(base, filepath.Join(mount, filepath.Base(direct)))
	if err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(rel, "mount-probe")
	denied := newBasicFilesystem(base)
	if _, err := denied.Usage(rel); err == nil {
		t.Fatal("junction OFF accepted external volume")
	}
	if fd, err := denied.OpenFile(leaf, OptMetadata|OptFollow|OptReadOnly, 0); err == nil {
		fd.Close()
		t.Fatal("junction OFF accepted external metadata")
	}
	allowed := newBasicFilesystem(base, &OptionJunctionsAsDirs{})
	target := newBasicFilesystem(direct)
	usage, err := allowed.Usage(rel)
	if err != nil {
		t.Fatal(err)
	}
	want, err := target.Usage(".")
	if err != nil {
		t.Fatal(err)
	}
	sourceUsage, err := denied.Usage(".")
	if err != nil {
		t.Fatal(err)
	}
	if usage.Total != want.Total || sourceUsage.Total == want.Total {
		t.Fatalf("mounted destination capacity mismatch: C=%+v D=%+v mount=%+v", sourceUsage, want, usage)
	}
	a, err := allowed.Lstat(leaf)
	if err != nil {
		t.Fatal(err)
	}
	b, err := target.Lstat("mount-probe")
	if err != nil {
		t.Fatal(err)
	}
	idA, err := InstallObjectIdentity(allowed, leaf, a)
	if err != nil {
		t.Fatal(err)
	}
	idB, err := InstallObjectIdentity(target, "mount-probe", b)
	if err != nil {
		t.Fatal(err)
	}
	if idA != idB {
		t.Fatalf("mount identity mismatch %s != %s", idA, idB)
	}
	t.Logf("mount volume capacity %d (source %d), same object ID %s", usage.Total, sourceUsage.Total, idA)
}
