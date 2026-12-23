// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"strings"
	"syscall"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// takesName reports whether HopsFS can hold a file or directory of this name. Its name column is
// latin1_general_cs, so the namenode refuses a character above U+00FF (NameNodeRpcServer.checkCollation),
// and a colon in any name (DFSUtilClient.isValidName). MySQL's latin1 is cp1252: of the control
// characters U+0080 to U+009F it has only the five below, and the others are stored as "?" though
// the namenode lets them pass. Bytes that are not UTF-8 read as U+FFFD here and there.
// A name is taken as it is given: a letter in two parts ("u" and U+0308) is refused and not
// composed, since a listing would then show another name than the program wrote.
func takesName(name string) bool {
	for _, r := range name {
		if r == ':' || r > 0xFF || r >= 0x80 && r <= 0x9F && !strings.ContainsRune("\u0081\u008d\u008f\u0090\u009d", r) {
			return false
		}
	}
	return true
}

// maxNameBytes is the longest name HopsFS takes, in bytes of UTF-8 (dfs.namenode.fs-limits.max-component-length,
// FSDirectory.verifyMaxComponentLength).
const maxNameBytes = 255

// checkNewName refuses a new name HopsFS cannot hold with ENAMETOOLONG or EINVAL, open(2)'s and rename(2)'s
// errors for it.
func (dir *DirINode) checkNewName(operation, name string) error {
	if len(name) > maxNameBytes {
		logger.Warn("Refused a name longer than HopsFS takes", logger.Fields{Operation: operation, Path: dir.AbsolutePathForChild(name)})
		return syscall.ENAMETOOLONG
	}
	if takesName(name) {
		return nil
	}
	logger.Warn("Refused a name HopsFS cannot hold: its characters must be Latin-1, without a colon",
		logger.Fields{Operation: operation, Path: dir.AbsolutePathForChild(name)})
	return syscall.EINVAL
}
