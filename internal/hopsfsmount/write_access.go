// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"os"
	"sync"
	"syscall"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// passedCheck remembers for the attribute TTL that HopsFS allowed the connection user an access to a
// path. A refusal is not remembered. The lock is held while HopsFS is asked: requests at the same time
// share the answer, and forget, which follows a chmod, ends an answer from before it. It is taken with
// a node's locks held and takes none of them.
type passedCheck struct {
	mu   sync.Mutex
	path string
	at   time.Time
}

func (c *passedCheck) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.path = ""
}

func (c *passedCheck) pass(fs *FileSystem, path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.path, c.at = path, fs.Clock.Now()
}

// ask returns EACCES, open(2)'s error, when HopsFS refuses the access.
func (c *passedCheck) ask(fs *FileSystem, path string, mode os.FileMode) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.path == path && fs.Clock.Now().Before(c.at.Add(CacheAttrsTimeDuration)) {
		return nil
	}
	err := fs.getDFSConnector().CheckAccess(path, mode)
	if err == nil {
		c.path, c.at = path, fs.Clock.Now()
		return nil
	}
	logger.Warn("Write access check failed", logger.Fields{Operation: CheckAccess, Path: path, Error: err})
	if err == syscall.EPERM {
		return syscall.EACCES
	}
	return err
}

// checkWriteAccess asks whether the connection user may make and replace names in the directory at path.
func (dir *baseDirNode) checkWriteAccess(path string) error {
	return dir.writeAccess.ask(dir.FileSystem, path, 0o3)
}

// checkWriteAccess asks whether the connection user may write the file. An upload replaces it, for which
// HopsFS checks the folder and not the file, so both are asked here. A path that is gone is left to the
// open. Caller holds fileMutex.
func (file *FileINode) checkWriteAccess() error {
	if file.unlinked.Load() {
		return nil // what is written stays local
	}
	_, parent := file.nameAndParent()
	if err := baseOf(parent).checkWriteAccess(parent.AbsolutePath()); err != nil && err != syscall.ENOENT {
		return err
	}
	if err := file.writeAccess.ask(file.FileSystem, file.AbsolutePath(), 0o2); err != nil && err != syscall.ENOENT {
		return err
	}
	return nil
}
