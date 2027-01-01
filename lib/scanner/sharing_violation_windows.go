// Copyright (C) 2027 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package scanner

import (
	"errors"

	"golang.org/x/sys/windows"
)

// IsSharingViolation reports the retryable Windows sharing error, including
// wrapped PathErrors. Access-denied and byte-range-lock errors are distinct.
func IsSharingViolation(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION)
}
