// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"sync"
	"time"
)

// attrCache holds a node's cached attributes and its parent, which with the
// attributes' Name give the node's path. It is embedded in FileINode and
// baseDirNode, and only these methods touch its fields.
//
// attrMu is the last lock taken: whatever a caller holds, no other lock is
// taken and no NameNode call is made while it is held, so it adds no lock
// order. A caller that reads, calls the NameNode and writes back holds it
// for neither step.
type attrCache struct {
	attrMu       sync.Mutex
	attr         Attrs
	parentPather Pather // nil for the mount root
	held         uint64 // HopsFS' id of the file that an open reader keeps, 0 for none: see takeStatus
	left         bool   // the node was taken out of its folder, as its name was gone or another file's
}

func (c *attrCache) attrs() Attrs {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.attr
}

// letGo says that no reader keeps the file any more.
func (c *attrCache) letGo() {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.held = 0
}

func (c *attrCache) isHeld() bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.held != 0
}

func (c *attrCache) setLeft(left bool) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.left = left
}

func (c *attrCache) hasLeft() bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.left
}

// opened sets what an open found: another file than the kernel looked up when other is set, and one
// that a reader keeps when held is set.
func (c *attrCache) opened(a *Attrs, other, held bool) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.attr.Size, c.attr.Mtime, c.attr.FileID = a.Size, a.Mtime, a.FileID
	if other {
		c.attr.Inode = a.FileID
	}
	if held {
		c.held = a.FileID
	}
}

// keepsHeld reports whether a reader holds the file, whose name is gone or another file's. The node
// then keeps its attributes until expires.
func (c *attrCache) keepsHeld(expires time.Time) bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	if c.held == 0 {
		return false
	}
	c.attr.Expires = expires
	return true
}

// takeStatus sets the attributes to what HopsFS says of the file under the node's name, which keeps
// its Name. When a reader holds another file, the node keeps that one's: the kernel would cut or pad
// the reads at the new file's size. It reports whether the status was taken. After one that was not,
// the node's own next stat asks HopsFS.
func (c *attrCache) takeStatus(a Attrs) bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	if c.held != 0 && a.FileID != 0 && c.held != a.FileID {
		c.attr.Expires = time.Time{}
		return false
	}
	a.Name = c.attr.Name
	c.attr = a
	return true
}

func (c *attrCache) setAttrs(a Attrs) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.attr = a
}

// updateAttrs changes some of the attributes in place. update runs with
// attrMu held, so it may only assign fields.
func (c *attrCache) updateAttrs(update func(*Attrs)) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	update(&c.attr)
}

func (c *attrCache) nameAndParent() (string, Pather) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.attr.Name, c.parentPather
}

func (c *attrCache) isRoot() bool {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	return c.parentPather == nil
}

// move records a rename of the node.
func (c *attrCache) move(parent Pather, name string) {
	c.attrMu.Lock()
	defer c.attrMu.Unlock()
	c.parentPather = parent
	c.attr.Name = name
	c.left = false
}
