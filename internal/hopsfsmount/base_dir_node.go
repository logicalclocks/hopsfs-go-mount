// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"hash/fnv"
	"os"
	"path"
	"sync"
	"syscall"
	"time"

	"bazil.org/fuse/fs"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// baseDirNode encapsulates the common cached directory state shared by real and virtual directories.
type baseDirNode struct {
	FileSystem    *FileSystem          // Pointer to the owning filesystem
	attrCache                          // Cached attributes and parent directory
	children      map[string]fs.Node   // Cached directory entries
	negativeCache map[string]time.Time // Caches "not found" results: name -> expiry time
	changing      map[string]bool      // names that a delete or a rename on its way to HopsFS takes or gives: see startChange
	childrenMutex sync.Mutex           // for concurrent read and updates of children/negativeCache/changing
	dirMutex      sync.Mutex           // One read or write operation on a directory at a time
	moveMutex     sync.RWMutex         // held while this mount renames the directory, and for reading while an upload makes a file below it: see holdPath
	writeAccess   passedCheck
	trackedNode
}

// A directory's negative cache is emptied when it reaches this many names, so
// a program probing for names that do not exist cannot grow it without bound.
const maxNegativeCacheEntries = 1024

func newDirINode(fileSystem *FileSystem, parent Pather, attrs Attrs) *DirINode {
	dir := &DirINode{
		baseDirNode: baseDirNode{
			FileSystem: fileSystem,
			attrCache:  attrCache{attr: attrs, parentPather: parent},
		},
	}
	dir.trackedNode.init(dir, parent, attrs.Name)
	return dir
}

func newFileINode(fileSystem *FileSystem, parent Pather, attrs Attrs) *FileINode {
	file := &FileINode{FileSystem: fileSystem, attrCache: attrCache{attr: attrs, parentPather: parent}}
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
// created under the same name since then is left alone. It reports whether it
// removed node.
func (dir *baseDirNode) removeChildIfSame(name string, node fs.Node) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.children[name] == node {
		dir.deleteChildLocked(name)
		return true
	}
	return false
}

// removeAndRetire is removeChildIfSame for a node whose name is no longer its own.
func (dir *baseDirNode) removeAndRetire(name string, node fs.Node) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.children[name] != node {
		return false
	}
	dir.deleteChildLocked(name)
	if file, ok := node.(*FileINode); ok {
		file.setLeft(true)
	}
	if tn := trackedOf(node); tn != nil {
		dir.FileSystem.tracker.retire(tn)
	}
	return true
}

// startChange says that a delete or a rename here changes what name is for, until end is called. The
// caller starts it before it looks for the file: one that left its folder, which it cannot find, does
// not get the name back meanwhile (putBack). Its close would bring back what the change took away.
func (dir *baseDirNode) startChange(name string) (end func()) {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if dir.changing == nil {
		dir.changing = make(map[string]bool)
	}
	dir.changing[name] = true
	return func() {
		dir.lockChildrenMutex()
		defer dir.unlockChildrenMutex()
		if delete(dir.changing, name); len(dir.changing) == 0 {
			dir.changing = nil
		}
	}
}

// putBack files node under name again, unless another node has the name, a delete here took it, or a
// change of the name is on its way.
func (dir *baseDirNode) putBack(name string, node *FileINode) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	if other, ok := dir.children[name]; ok && other != fs.Node(node) || node.unlinked.Load() || dir.changing[name] {
		return false
	}
	if dir.children == nil {
		dir.children = make(map[string]fs.Node)
	}
	dir.children[name] = node
	node.setLeft(false)
	return true
}

func (dir *baseDirNode) hasChild(name string, node fs.Node) bool {
	dir.lockChildrenMutex()
	defer dir.unlockChildrenMutex()

	return dir.children[name] == node
}

// addOrUpdateChild returns the node cached under name with attrs applied,
// creating it, with parent as its parent directory, when there is none of the
// right type.
//
// attrs can be older than an open of the file: the listing or lookup was answered
// before it. So a file that a reader holds stays under its name, also when a listing
// has a directory there, and its own next stat decides (refreshAttrsFromParent).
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
				n.setAttrs(attrs)
				return node
			}
		case *FileINode:
			if (!isDir || listed && n.isHeld()) && !n.is(nodeDead) {
				n.takeStatus(attrs)
				return node
			}
		}
		dir.deleteChildLocked(name)
		if tn := trackedOf(node); tn != nil {
			tracker.retire(tn)
		}
	}

	if listed && tracker.listingFull() {
		return nil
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

// lookUpAgain has the kernel forget which node name is for. It does so outside the request, which may
// hold the folder's lock in the kernel.
func (dir *baseDirNode) lookUpAgain(parent Pather, name string) {
	if invalidate := dir.FileSystem.invalidateEntry; invalidate != nil {
		go invalidate(parent.(fs.Node), name)
	}
}

// refreshAttrsFromParent stats the backend for the node self, whose cached
// attributes and parent are cache, for an Attr request. It makes no node and
// puts none in the children map: Attr runs without the parent's lock, beside
// a remove or rename of the name. A failed stat takes self out of the map,
// leaving a node made under the name since, and records nothing as absent:
// only a lookup, which holds the directory's lock, does. When the path has
// become a directory where self is a file, or the reverse, self is taken out
// of the map so that the next lookup makes the right node.
//
// A file that a reader holds keeps its attributes when its name is gone or is
// another file's, and leaves the map. Any other error tells nothing about its name,
// and changes nothing. Callers hold the file's fileMutex, as its Open does, so the
// answer is not older than the open. It is used under fileHandleMutex, which the
// first write holds while it copies the file: the node leaves before the copy, or
// the file has its local copy and the answer is dropped. wait is false for a caller
// that must not wait for such a copy: then a busy file stays as it is.
//
// The stat runs beside renames, so its answer can be about a path that a
// rename of self or of a directory above it is changing. Writing neither the
// name nor an absent entry keeps the cost of such an answer to that one
// request's error, or attributes that expire with the cache.
func refreshAttrsFromParent(cache *attrCache, self fs.Node, operation string, wait bool) error {
	name, parent := cache.nameAndParent()
	dir := baseOf(parent)
	if dir == nil {
		return syscall.ENOENT
	}
	// parent's own AbsolutePath: a virtual directory answers with its backend path.
	backendPath := path.Join(parent.AbsolutePath(), name)
	a, err := dir.FileSystem.getDFSConnector().Stat(backendPath)
	if file, ok := self.(*FileINode); ok {
		if wait {
			file.lockFileHandles()
		} else if !file.fileHandleMutex.TryLock() {
			return nil
		}
		defer file.unlockFileHandles()
		if _, local := file.fileProxy.(*LocalRWFileProxy); local {
			return nil
		}
	}
	if err != nil {
		logger.Info("Stat failed on backend", logger.Fields{Operation: operation, Path: backendPath, Error: err})
		if err != syscall.ENOENT && cache.isHeld() {
			return err
		}
		// A rename of self can have filed another node under name since,
		// which this answer is not about.
		removed := dir.removeAndRetire(name, self)
		if err == syscall.ENOENT && cache.keepsHeld(dir.FileSystem.Clock.Now().Add(CacheAttrsTimeDuration)) {
			if removed {
				dir.lookUpAgain(parent, name)
			}
			return nil
		}
		return err
	}
	wasDir := cache.attrs().Mode.IsDir()
	// The name exists, whatever an earlier failed stat recorded.
	dir.removeNegativeCacheEntry(name)
	// a.Name is only the last element of backendPath, which a rename may have
	// changed since: the node keeps the name it has.
	if cache.takeStatus(a) {
		if a.Mode.IsDir() != wasDir {
			dir.removeChildIfSame(name, self)
		}
	} else {
		cache.keepsHeld(a.Expires)
		if dir.removeAndRetire(name, self) {
			dir.lookUpAgain(parent, name)
		}
	}
	logger.Info("Stat successful on backend", logger.Fields{Operation: operation, Path: backendPath, FileSize: a.Size,
		IsDir: a.Mode.IsDir(), IsRegular: a.Mode.IsRegular()})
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
		return n.attrs(), true
	case *VirtualDirINode:
		return n.attrs(), true
	case *FileINode:
		return n.attrs(), true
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
