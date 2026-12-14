// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package model

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/syncthing/syncthing/lib/osutil"
	"github.com/syncthing/syncthing/lib/protocol"
)

var errPullGenerationChanged = errors.New("pull generation changed")
var errRollingBasisModified = errors.New("rolling local basis modified")

// Compare the version, ordered strong blocks and metadata, not the provider's
// sequence or weak signatures. Offsets are derived from ordered block lengths.
// Use strict metadata equality here: an ambiguous target is retried rather
// than installed on the basis of a weaker comparison.
func samePullGeneration(a, b protocol.FileInfo) bool {
	const transient = protocol.FlagLocalGlobal | protocol.FlagLocalNeeded
	if osutil.NormalizedFilename(a.Name) != osutil.NormalizedFilename(b.Name) ||
		a.Type != b.Type || a.Deleted != b.Deleted ||
		a.LocalFlags&^transient != b.LocalFlags&^transient ||
		!a.Version.Equal(b.Version) || a.Size != b.Size || a.BlockSize() != b.BlockSize() ||
		a.ModifiedS != b.ModifiedS || a.ModifiedNs != b.ModifiedNs || a.ModifiedBy != b.ModifiedBy ||
		a.NoPermissions != b.NoPermissions || a.Permissions != b.Permissions ||
		!bytes.Equal(a.SymlinkTarget, b.SymlinkTarget) ||
		!bytes.Equal(a.BlocksHash, b.BlocksHash) ||
		!bytes.Equal(a.PreviousBlocksHash, b.PreviousBlocksHash) ||
		!bytes.Equal(a.Encrypted, b.Encrypted) ||
		a.EncryptionTrailerSize != b.EncryptionTrailerSize ||
		!reflect.DeepEqual(a.Platform, b.Platform) || len(a.Blocks) != len(b.Blocks) {
		return false
	}
	for i, block := range a.Blocks {
		other := b.Blocks[i]
		if block.Size != other.Size || !bytes.Equal(block.Hash, other.Hash) {
			return false
		}
	}
	return true
}

type pullGenerationReader interface {
	GetGlobalFile(folder, name string) (protocol.FileInfo, bool, error)
	GetDeviceFile(folder string, device protocol.DeviceID, name string) (protocol.FileInfo, bool, error)
}

// checkPullGeneration is optimistic: no database transaction or state lock
// spans filesystem I/O. Once installation starts, the installed version must
// be recorded even if a newer global version appears.
func checkPullGeneration(ctx context.Context, database pullGenerationReader, folder string, target, basis protocol.FileInfo, hasBasis bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	global, ok, err := database.GetGlobalFile(folder, target.Name)
	if err != nil {
		return fmt.Errorf("checking global pull generation: %w", err)
	}
	if !ok || global.IsInvalid() || global.IsIgnored() || global.IsDeleted() ||
		global.Type != protocol.FileInfoTypeFile || !samePullGeneration(target, global) {
		return fmt.Errorf("%w: global target", errPullGenerationChanged)
	}
	local, ok, err := database.GetDeviceFile(folder, protocol.LocalDeviceID, target.Name)
	if err != nil {
		return fmt.Errorf("checking local pull generation: %w", err)
	}
	if ok != hasBasis || (ok && !samePullGeneration(basis, local)) {
		return fmt.Errorf("%w: local basis", errPullGenerationChanged)
	}
	return ctx.Err()
}

// installedGenerationObsolete runs after a confirmed index commit. A new
// global target must not change the receipt's already committed outcome.
func installedGenerationObsolete(database pullGenerationReader, folder string, installed protocol.FileInfo) (bool, error) {
	global, ok, err := database.GetGlobalFile(folder, installed.Name)
	if err != nil {
		return false, err
	}
	return !ok || global.IsInvalid() || global.IsIgnored() || global.IsDeleted() ||
		global.Type != protocol.FileInfoTypeFile || !sameInstallGeneration(installed, global), nil
}
