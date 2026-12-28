// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"strings"
	"syscall"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// hopsFSHoldsName reports whether HopsFS stores a file or directory name as it
// is given. The namenode refuses a character above U+00FF, since its name
// column is latin1_general_cs (NameNodeRpcServer.checkCollation), and a colon
// (DFSUtilClient.isValidName). It lets U+0080 to U+009F pass, but MySQL's
// latin1 is cp1252, which has only five of them, and the rest are stored as
// "?". Bytes that are not UTF-8 range as U+FFFD and are refused, as the
// namenode decodes them. Nothing is normalized: "u" followed by U+0308 is
// refused, not composed, so a listing never shows another name than the one
// written.
func hopsFSHoldsName(name string) bool {
	for _, r := range name {
		switch {
		case r == ':', r > 0xFF:
			return false
		case r >= 0x80 && r <= 0x9F:
			switch r {
			case 0x81, 0x8D, 0x8F, 0x90, 0x9D:
			default:
				return false
			}
		}
	}
	return true
}

// checkNewName refuses a name HopsFS cannot hold before the namenode is asked:
// EINVAL for a name with a colon, EILSEQ for any other. EINVAL alone would not
// do, since rename(2) gives it another meaning and mv reports it as a move
// into a subdirectory of itself.
func (dir *DirINode) checkNewName(operation, name string) error {
	if hopsFSHoldsName(name) {
		return nil
	}
	logger.Warn("Refused a name HopsFS cannot store as given: a colon, or a character outside its Latin-1 set",
		logger.Fields{Operation: operation, Path: dir.AbsolutePathForChild(name)})
	if strings.ContainsRune(name, ':') {
		return syscall.EINVAL
	}
	return syscall.EILSEQ
}
