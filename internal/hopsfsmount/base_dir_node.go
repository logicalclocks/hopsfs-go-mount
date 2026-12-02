// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"hash/fnv"
	"os"
	"sync"
	"syscall"
	"time"

	"bazil.org/fuse/fs"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// baseDirNode encapsulates the common cached directory state shared by real and virtual directories.
type baseDirNode struct {
	FileSystem    *FileSystem          // Pointer to the owning filesystem
	Attrs         Attrs                // Cached attributes of the directory, TODO: add TTL
	Parent        Pather               // Pointer to the parent directory (allows computing fully-qualified paths on demand)
	children      map[string]fs.Node   // Cached directory entries
	negativeCache map[string]time.Time // Caches "not found" results: name -> expiry time
	childrenMutex sync.Mutex           // for concurrent read and updates of children/negativeCache
	dirMutex      sync.Mutex           // One read or write operation on a directory at a time
	trackedNode
}

// A directory's negative cache is emptied when it reaches this many names, so
// a program probing for names that do not exist cannot grow it without bound.
const maxNegativeCacheEntries = 1024

func newDirINode(fileSystem *FileSystem, parent Pather, attrs Attrs) *DirINode {
	dir := &DirINode{
		baseDirNode: baseDirNode{
			FileSystem: fileSystem,
			Parent:     parent,
			Attrs:      attrs,
		},
	}
	dir.trackedNode.init(dir, parent, attrs.Name)
	return dir
}

func newFileINode(fileSystem *FileSystem, parent Pather, attrs Attrs) *FileINode {
	file := &FileINode{FileSystem: fileSystem, Parent: parent, Attrs: attrs}
	file.trackedNode.init(file, parent, attrs.Name)
	return file
}

// getChildInode returns the node cached under name, or nil. A dead node is
// removed and reported as absent.
func (dir *baseDirNode) getChildInode(operation, name string) fs.Node {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	node := dir.children[name]
	if node != nil && nodeIsDead(node) {
		dir.deleteChildLocked(name)
		return nil
	}
	return node
}

// deleteChildLocked removes name and releases the map once it is empty: a Go
// map keeps its buckets after its entries are deleted.
func (dir *baseDirNode) deleteChildLocked(name string) {
	delete(dir.children, name)
	if len(dir.children) == 0 {
		dir.children = nil
	}
}

// removeChildInode removes whatever node is cached under name, because the
// name no longer refers to it on the backend.
func (dir *baseDirNode) removeChildInode(operation, name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if node, ok := dir.children[name]; ok {
		dir.deleteChildLocked(name)
		if tn := trackedOf(node); tn != nil {
			dir.FileSystem.tracker.retire(tn)
		}
	}
}

// removeChildIfSame removes name only while it still maps to node, so a node
// created under the same name since then is left alone.
func (dir *baseDirNode) removeChildIfSame(name string, node fs.Node) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.children[name] == node {
		dir.deleteChildLocked(name)
	}
}

func (dir *baseDirNode) hasChild(name string, node fs.Node) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	return dir.children[name] == node
}

// addOrUpdateChild returns the node cached under name with attrs applied,
// creating it with parent as its Parent when there is none of the right type.
//
// listed marks a call from a directory listing, whose entries the kernel has
// not asked for. A node it creates is unreferenced, and when the mount already
// holds as many of those as it may, no node is created and nil is returned.
func (dir *baseDirNode) addOrUpdateChild(parent Pather, name string, attrs Attrs, listed bool) fs.Node {
	tracker := dir.FileSystem.tracker
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	isDir := attrs.Mode&os.ModeDir != 0
	if node, ok := dir.children[name]; ok {
		switch n := node.(type) {
		case *DirINode:
			if isDir && !n.is(nodeDead) {
				n.Attrs = attrs
				return node
			}
		case *FileINode:
			if !isDir && !n.is(nodeDead) {
				n.Attrs = attrs
				return node
			}
		}
		dir.deleteChildLocked(name)
		if tn := trackedOf(node); tn != nil {
			tracker.retire(tn)
		}
	}

	var node fs.Node
	var tn *trackedNode
	if isDir {
		child := newDirINode(dir.FileSystem, parent, attrs)
		node, tn = child, &child.trackedNode
	} else {
		child := newFileINode(dir.FileSystem, parent, attrs)
		node, tn = child, &child.trackedNode
	}
	if listed && !tracker.addListed(tn, attrs.Expires) {
		return nil
	}
	if dir.children == nil {
		dir.children = make(map[string]fs.Node)
	}
	dir.children[name] = node
	return node
}

// used in rename. when an inode is moved from one dir to another
func (dir *baseDirNode) adoptChildInode(operation, name string, node fs.Node) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.children == nil {
		dir.children = make(map[string]fs.Node)
	}

	if _, ok := dir.children[name]; ok {
		logger.Debug("Children's List. Adopted inode. Replaced existing node ", logger.Fields{Operation: operation, Child: name, NumChildren: len(dir.children)})
	} else {
		logger.Debug("Children's List. Adopted inode. Added new node ", logger.Fields{Operation: operation, Child: name, NumChildren: len(dir.children)})
	}

	dir.children[name] = node
}

func (dir *baseDirNode) checkNegativeCache(operation, name string) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.negativeCache == nil {
		return false
	}

	expiry, ok := dir.negativeCache[name]
	if !ok {
		return false
	}

	if dir.FileSystem.Clock.Now().After(expiry) {
		delete(dir.negativeCache, name)
		return false
	}

	logger.Debug("Negative cache hit", logger.Fields{Operation: operation, Child: name})
	return true
}

// addNegativeCacheEntry adds a name to the negative cache with TTL = CacheAttrsTimeDuration.
// Must NOT hold childrenMutex when calling this.
func (dir *baseDirNode) addNegativeCacheEntry(name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.negativeCache == nil || len(dir.negativeCache) >= maxNegativeCacheEntries {
		dir.negativeCache = make(map[string]time.Time)
	}

	dir.negativeCache[name] = dir.FileSystem.Clock.Now().Add(CacheAttrsTimeDuration)
}

// removeNegativeCacheEntry removes a name from the negative cache.
// Must NOT hold childrenMutex when calling this.
func (dir *baseDirNode) removeNegativeCacheEntry(name string) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.negativeCache != nil {
		delete(dir.negativeCache, name)
	}
}

func (dir *baseDirNode) lockMutex() {
	dir.dirMutex.Lock()
}

func (dir *baseDirNode) unlockMutex() {
	dir.dirMutex.Unlock()
}

func (dir *baseDirNode) lockChildrenMutex() {
	dir.childrenMutex.Lock()
}

func (dir *baseDirNode) unlockChildrenMutex() {
	dir.childrenMutex.Unlock()
}

// inodeStatter is the interface satisfied by directory nodes that can stat their
// children against the backend. Used by parentStatInodeInHopsFS to dispatch a stat
// through a parent of unknown concrete type.
type inodeStatter interface {
	Pather
	statInodeInHopsFS(operation, name string, attrs *Attrs) (fs.Node, error)
}

// parentStatInodeInHopsFS stats name as a child of parent (real or synthetic), dispatching
// through the concrete type's statInodeInHopsFS so AbsolutePath resolves correctly.
// Returns ENOENT if parent is nil or does not implement inodeStatter.
func parentStatInodeInHopsFS(parent Pather, operation, name string, attrs *Attrs) (fs.Node, error) {
	if parent == nil {
		return nil, syscall.ENOENT
	}
	if statter, ok := parent.(inodeStatter); ok {
		return statter.statInodeInHopsFS(operation, name, attrs)
	}
	return nil, syscall.ENOENT
}

// refreshAttrsFromParent re-stats the node self through its parent, for an
// Attr request. After a failed stat the parent has dropped self's entry, so
// the next stat that succeeds makes a new node under the name. No request
// hands that node to the kernel and no listing made it, so nothing would ever
// free it: it is dropped here.
func refreshAttrsFromParent(parent Pather, self fs.Node, operation, name string, attrs *Attrs) error {
	node, err := parentStatInodeInHopsFS(parent, operation, name, attrs)
	if err != nil {
		return err
	}
	if tn := trackedOf(node); node != self && tn != nil && tn.is(nodeNew) {
		dir := baseOf(parent)
		dir.removeChildIfSame(name, node)
		dir.FileSystem.tracker.retire(tn)
	}
	return nil
}

// syntheticInodeBase places all synthetic inode numbers in [2^62, 2^63), well above
// any plausible HopsFS backend inode (which grow monotonically from a small base)
// and within the positive range of a signed 64-bit integer.
const syntheticInodeBase uint64 = 1 << 62

// syntheticInode returns a deterministic inode number for key (typically a virtual
// path), placed in the synthetic range so it cannot collide with a backend inode.
// The same key always maps to the same number across mount sessions and hosts.
func syntheticInode(key string) uint64 {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(key))
	return syntheticInodeBase | (hasher.Sum64() & (syntheticInodeBase - 1))
}

// nodeAttrs extracts the cached Attrs from any known inode type.
// Returns (Attrs{}, false) for unrecognized node types.
func nodeAttrs(node fs.Node) (Attrs, bool) {
	switch n := node.(type) {
	case *DirINode:
		return n.Attrs, true
	case *VirtualDirINode:
		return n.Attrs, true
	case *FileINode:
		return n.Attrs, true
	default:
		return Attrs{}, false
	}
}

// nodeAttrsFresh reports whether node's cached attrs are still valid at now.
// Returns false for unknown node types and for a zero-valued Expires.
func nodeAttrsFresh(node fs.Node, now time.Time) bool {
	attrs, ok := nodeAttrs(node)
	if !ok {
		return false
	}
	return !now.After(attrs.Expires)
}
