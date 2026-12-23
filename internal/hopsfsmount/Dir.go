// Copyright (c) Microsoft. All rights reserved.
// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"github.com/colinmarc/hdfs/v2"
	"os"
	"path"
	"sync/atomic"
	"syscall"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"golang.org/x/net/context"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// DirINode represents a real backend-backed directory node.
type DirINode struct {
	baseDirNode
	// Set when an entry is made, removed or renamed through the mount, which
	// changes the directory's mtime on the backend: the next Attr stats it
	// again, however long its cached attributes were to last. Atomic, since a
	// rename into this directory holds the source directory's lock only.
	entriesChanged atomic.Bool
}

// Verify that *DirINode implements necesary FUSE interfaces
var _ fs.Node = (*DirINode)(nil)
var _ fs.HandleReadDirAller = (*DirINode)(nil)
var _ fs.NodeStringLookuper = (*DirINode)(nil)
var _ fs.NodeMkdirer = (*DirINode)(nil)
var _ fs.NodeRemover = (*DirINode)(nil)
var _ fs.NodeRenamer = (*DirINode)(nil)
var _ fs.NodeRegistrar = (*DirINode)(nil)
var _ fs.NodeSymlinker = (*DirINode)(nil)
var _ fs.NodeReadlinker = (*DirINode)(nil)
var _ fs.NodeLinker = (*DirINode)(nil)
var _ fs.NodeCreater = (*DirINode)(nil)
var _ fs.NodeFsyncer = (*DirINode)(nil)

// AbsolutePath returns the absolute backend path of this real directory node by
// walking up the parent chain. Defined on *DirINode (not the embedded baseDirNode)
// so that callers from within methods on this type get the correct dispatch when
// they call dir.AbsolutePath() in operational code.
func (dir *DirINode) AbsolutePath() string {
	name, parent := dir.nameAndParent()
	if parent == nil {
		return dir.FileSystem.SrcDir
	}
	return path.Join(parent.AbsolutePath(), name)
}

// AbsolutePathForChild returns the absolute backend path of a named child.
func (dir *DirINode) AbsolutePathForChild(name string) string {
	return path.Join(dir.AbsolutePath(), name)
}

// Responds on FUSE request to get directory attributes.
func (dir *DirINode) Attr(ctx context.Context, a *fuse.Attr) error {
	dir.lockMutex()
	defer dir.unlockMutex()

	if dir.entriesChanged.Swap(false) || dir.FileSystem.Clock.Now().After(dir.attrs().Expires) {
		var err error
		if dir.isRoot() {
			err = dir.refreshRootAttrs()
		} else {
			err = refreshAttrsFromParent(&dir.attrCache, dir, GetattrDir, true)
		}
		if err != nil {
			return err
		}
	} else {
		cached := dir.attrs()
		logger.Info("Stat successful. Returning from Cache ", logger.Fields{Operation: GetattrDir, Path: path.Join(dir.AbsolutePath()), FileSize: cached.Size,
			IsDir: cached.Mode.IsDir(), IsRegular: cached.Mode.IsRegular()})
	}
	attrs := dir.attrs()
	return attrs.ConvertAttrToFuse(a)
}

// Responds on FUSE request to lookup the directory.
func (dir *DirINode) Lookup(ctx context.Context, name string) (fs.Node, error) {
	dir.lockMutex()
	defer dir.unlockMutex()

	return dir.LookupInt(Lookup, name)
}

// LookupInt is the unlocked form of Lookup. Callers (Lookup itself, renameInt) must
// already hold dir.dirMutex.
func (dir *DirINode) LookupInt(opName string, name string) (fs.Node, error) {
	if dir.isRoot() && dir.FileSystem.HasVirtualDirectory() {
		if node, handled, err := dir.FileSystem.lookupVirtualRoot(dir, opName, name); handled || err != nil {
			return node, err
		}
	}

	if !dir.FileSystem.IsPathAllowed(dir.AbsolutePathForChild(name)) {
		return nil, syscall.ENOENT
	}

	if node := dir.getChildInode(opName, name); node != nil {
		// While a reader holds the file, another client may have deleted it, or saved over it.
		if file, ok := node.(*FileINode); ok {
			if err := file.refreshHeld(opName); err != nil {
				return nil, err
			}
		}
		if dir.hasChild(name, node) {
			return node, nil
		}
	}

	// Check negative cache before hitting the backend.
	if dir.checkNegativeCache(opName, name) {
		return nil, syscall.ENOENT
	}

	if len(name) > maxNameBytes {
		return nil, syscall.ENAMETOOLONG
	}
	if !takesName(name) {
		return nil, syscall.ENOENT
	}

	if dir.FileSystem.tracker.refusesNewNodes() {
		return nil, syscall.ENOMEM
	}

	var attrs Attrs
	node, err := dir.statInodeInHopsFS(opName, name, &attrs)
	if err != nil {
		return nil, err
	}
	return node, nil
}

// Responds on FUSE request to read directory.
func (dir *DirINode) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	dir.lockMutex()
	defer dir.unlockMutex()

	absolutePath := dir.AbsolutePath()
	logger.Info("Read directory", logger.Fields{Operation: ReadDir, Path: absolutePath})

	// The listing itself is held in memory until the kernel has read it.
	if dir.FileSystem.tracker.refusesNewNodes() {
		return nil, syscall.ENOMEM
	}

	allAttrs, err := dir.FileSystem.getDFSConnector().ReadDir(absolutePath)
	if err != nil {
		logger.Warn("Failed to list DFS directory", logger.Fields{Operation: ReadDir, Path: absolutePath, Error: err})
		return nil, err
	}
	// Counted from the end of the listing, so the stats that follow it (ls -l,
	// du) find every entry's attributes valid however long the listing took.
	// A node the listing makes and the kernel never looks up is dropped then.
	listingExpires := dir.FileSystem.Clock.Now().Add(CacheListingAttrsDuration)

	entries := make([]fuse.Dirent, 0, len(allAttrs))
	for _, a := range allAttrs {
		if dir.FileSystem.IsPathAllowed(dir.AbsolutePathForChild(a.Name)) {
			entries = append(entries, fuse.Dirent{
				Inode: a.Inode,
				Name:  a.Name,
				Type:  a.FuseNodeType(),
			})
			a.Expires = listingExpires
			dir.addOrUpdateChild(dir, a.Name, a, true)
		}
	}

	if dir.isRoot() && dir.FileSystem.HasVirtualDirectory() {
		var err error
		entries, err = dir.FileSystem.appendVirtualRootEntries(dir, entries)
		if err != nil {
			return nil, err
		}
	}
	return entries, nil
}

// Responds on FUSE Mkdir request.
func (dir *DirINode) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fs.Node, error) {
	dir.lockMutex()
	defer dir.unlockMutex()

	targetPath := dir.AbsolutePathForChild(req.Name)
	if err := dir.FileSystem.checkPathChangeAllowed(Mkdir, targetPath); err != nil {
		return nil, err
	}
	if err := dir.checkNewName(Mkdir, req.Name); err != nil {
		return nil, err
	}

	if dir.FileSystem.tracker.refusesNewNodes() {
		return nil, syscall.ENOMEM
	}

	// check user and group information first.
	userName, err := getUserName(req.Uid)
	if err != nil {
		logger.Error("Unable to find user information. ", logger.Fields{Operation: Mkdir,
			Path: targetPath, UID: req.Uid, HopsFSUserName: GetConnectionUser()})
		return nil, err
	}

	groupName, err := getGroupName(dir.AbsolutePathForChild(req.Name), req.Gid)
	if err != nil {
		logger.Error("Unable to find group information. ", logger.Fields{Operation: Mkdir,
			Path: targetPath, GID: req.Gid,
			GetGroupFromHopsFSDatasetPath: UseGroupFromHopsFsDatasetPath})
		return nil, err
	}
	req.Mode = ComputePermissions(req.Mode)
	err = dir.FileSystem.getDFSConnector().MkdirWithGroup(targetPath, req.Mode, groupName)
	if err != nil {
		logger.Info("mkdir failed", logger.Fields{Operation: Mkdir, Path: targetPath, Error: err})
		return nil, err
	}
	logger.Debug("mkdir successful with group", logger.Fields{Operation: Mkdir, Path: targetPath, Group: groupName})
	dir.entriesChanged.Store(true)

	dir.removeNegativeCacheEntry(req.Name)
	newInode := dir.addOrUpdateChildInodeAttrs(Mkdir, req.Name,
		Attrs{
			Name:         req.Name,
			Mode:         req.Mode | os.ModeDir,
			Uid:          req.Uid,
			Gid:          req.Gid,
			DFSUserName:  userName,
			DFSGroupName: groupName,
		})
	if made, ok := newInode.(*DirINode); ok && req.Mode&0o300 == 0o300 {
		made.writeAccess.pass(dir.FileSystem, targetPath) // this user owns it
	}
	return newInode, nil
}

// Responds on FUSE Create request.
func (dir *DirINode) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fs.Node, fs.Handle, error) {
	dir.lockMutex()
	defer dir.unlockMutex()

	targetPath := dir.AbsolutePathForChild(req.Name)
	if err := dir.FileSystem.checkPathChangeAllowed(Create, targetPath); err != nil {
		return nil, nil, err
	}
	if err := dir.checkNewName(Create, req.Name); err != nil {
		return nil, nil, err
	}
	req.Mode = ComputePermissions(req.Mode)
	logger.Info("Creating a new file", logger.Fields{Operation: Create, Path: targetPath, Mode: req.Mode, Flags: req.Flags})

	if dir.FileSystem.tracker.refusesNewNodes() {
		return nil, nil, syscall.ENOMEM
	}

	// first determine the usename and grup name for the new file
	userName, err := getUserName(req.Uid)
	if err != nil {
		logger.Error("Unable to find user information. ", logger.Fields{Operation: Create,
			Path: targetPath, UID: req.Uid, HopsFSUserName: GetConnectionUser()})
		return nil, nil, err
	}

	groupName, err := getGroupName(dir.AbsolutePathForChild(req.Name), req.Gid)
	if err != nil {
		logger.Error("Unable to find group information. ", logger.Fields{Operation: Create,
			Path: targetPath, GID: req.Gid,
			GetGroupFromHopsFSDatasetPath: UseGroupFromHopsFsDatasetPath})
		return nil, nil, err
	}

	newFileAttrs := Attrs{
		Name:         req.Name,
		Mode:         req.Mode,
		Uid:          req.Uid,
		Gid:          req.Gid,
		DFSUserName:  userName,
		DFSGroupName: groupName,
	}

	dir.removeNegativeCacheEntry(req.Name)
	// A file that a program has open can get its name back after the lookup that said the name was
	// absent (stagingForWrite). ESTALE has the kernel look the name up again and open that file.
	if open, ok := dir.getChildInode(Create, req.Name).(*FileINode); ok && (open.isHeld() || open.heldBeside(nil)) {
		return nil, nil, syscall.ESTALE
	}
	file := (dir.addOrUpdateChildInodeAttrs(Create, req.Name, newFileAttrs)).(*FileINode)
	handle, err := file.NewFileHandle(false, req.Flags)
	if err == syscall.ESTALE {
		return nil, nil, err // the same, right after the check: the file stays in its folder
	}
	if err == syscall.EEXIST && req.Flags&fuse.OpenExclusive == 0 {
		// The kernel sends CREATE when the lookup before it said the name was
		// absent: this mount's negative cache, or another client created the
		// file since. Without O_EXCL, open(2) on an existing file succeeds,
		// but through the kernel's permission check on the file, which a
		// CREATE never gets (the kernel checked the directory only). ESTALE
		// makes the kernel look the path up again, with the name gone from
		// the negative cache now, and open the file it finds as an OPEN.
		logger.Info("Create of an existing file, sending the kernel back to look it up", logger.Fields{Operation: Create, Path: targetPath, Flags: req.Flags})
		dir.discardChild(req.Name, file)
		return nil, nil, syscall.ESTALE
	}
	if err == nil {
		// update the attributes of the file now.
		var attrs Attrs
		if _, err = dir.statInodeInHopsFS(Create, req.Name, &attrs); err == nil {
			file.setAttrs(attrs)
		}
	}
	if err != nil {
		logger.Error("File creation failed", logger.Fields{Operation: Create, Path: targetPath, Mode: req.Mode, Flags: req.Flags, Error: err})
		// NewFileHandle registered the handle, which the kernel never receives.
		if handle != nil {
			handle.Release(ctx, nil)
		}
		dir.discardChild(req.Name, file)
		return nil, nil, err
	}
	dir.entriesChanged.Store(true)
	// Note: handle is already added to activeHandles inside NewFileHandle
	// File created with groupname parameter - no chown needed
	logger.Debug("File created with group", logger.Fields{
		Operation: Create,
		Path:      targetPath,
		User:      userName,
		Group:     groupName,
	})

	return file, handle, nil
}

// Responds on FUSE Remove request.
func (dir *DirINode) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	dir.lockMutex()
	defer dir.unlockMutex()

	targetPath := dir.AbsolutePathForChild(req.Name)
	if err := dir.FileSystem.checkPathChangeAllowed(Remove, targetPath); err != nil {
		return err
	}

	logger.Debug("Removing path", logger.Fields{Operation: Remove, Path: targetPath})
	defer dir.startChange(req.Name)()
	file, _ := dir.getChildInode(Remove, req.Name).(*FileINode)
	locked := file != nil && file.lockForUnlink()
	if locked {
		defer file.unlockData()
	}
	if file != nil {
		file.nameMutex.Lock()
		defer file.nameMutex.Unlock()
	}
	err := dir.FileSystem.getDFSConnector().Remove(targetPath)
	if err == nil {
		dir.entriesChanged.Store(true)
		if file != nil {
			file.unlink(locked)
		}
		dir.removeChildInode(Remove, req.Name)
		dir.addNegativeCacheEntry(req.Name)
		if StagingCache != nil {
			StagingCache.Remove(targetPath)
		}
		logger.Info("Removed path", logger.Fields{Operation: Remove, Path: targetPath})
	} else {
		logger.Warn("Failed to remove path", logger.Fields{Operation: Remove, Path: targetPath, Error: err})
		if file != nil && dir.isGone(targetPath, err) {
			// The error stands: when another client was first, only that one has deleted the file.
			file.unlink(locked)
			dir.removeAndRetire(req.Name, file)
		}
	}
	return err
}

// Responds on FUSE Rename request.
func (srcParent *DirINode) Rename(ctx context.Context, req *fuse.RenameRequest, dstParentDir fs.Node) error {
	srcParent.lockMutex()
	defer srcParent.unlockMutex()

	return srcParent.renameInt(Rename, req.OldName, req.NewName, dstParentDir, hdfs.RENAME_OPTION_NONE)
}

// Responds on FUSE Rename request.
func (srcParent *DirINode) Rename2(ctx context.Context, req *fuse.Rename2Request, dstParentDir fs.Node) error {
	srcParent.lockMutex()
	defer srcParent.unlockMutex()

	if req.Flags&fuse.RENAME_EXCHANGE == fuse.RENAME_EXCHANGE ||
		req.Flags&fuse.RENAME_WHITEOUT == fuse.RENAME_WHITEOUT {
		logger.Error("Rename2. Unsupported Flags ", logger.Fields{Operation: Rename2, Flags: req.Flags.String()})
		return syscall.EINVAL
	}

	options := hdfs.RENAME_OPTION_NONE
	if req.Flags&fuse.RENAME_NOREPLACE == fuse.RENAME_NOREPLACE {
		options = options | hdfs.RENAME_NOREPLACE
	}

	return srcParent.renameInt(Rename2, req.OldName, req.NewName, dstParentDir, hdfs.RenameOptions(options))
}

// Responds on FUSE Chmod request.
func (dir *DirINode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	dir.lockMutex()
	defer dir.unlockMutex()

	path := dir.AbsolutePath()

	if req.Valid.Size() {
		logger.Error(fmt.Sprintf("Unsupported operation. Can not set size of a directory"), logger.Fields{Operation: Chmod, Path: path})
		return syscall.ENOTSUP
	}

	if req.Valid.Mode() || req.Valid.Uid() || req.Valid.Gid() {
		defer dir.writeAccess.forget()
	}
	if req.Valid.Mode() {
		if err := ChmodOp(&dir.attrCache, dir.FileSystem, path, req, resp); err != nil {
			logger.Warn("Setattr (chmod) failed. ", logger.Fields{Operation: Chmod, Path: path, Mode: req.Mode})
			return err
		}
	}

	if req.Valid.Uid() || req.Valid.Gid() {
		if err := SetAttrChownOp(&dir.attrCache, dir.FileSystem, path, req, resp); err != nil {
			logger.Warn("Setattr (chown/chgrp )failed", logger.Fields{Operation: Chmod, Path: path, UID: req.Uid, GID: req.Gid})
			return err
		}
	}

	if err := UpdateTS(&dir.attrCache, dir.FileSystem, path, req, resp); err != nil {
		return err
	}

	return nil
}

// Symlink/Readlink/Link/Fsync are not supported on real directories. They live on the
// outer type rather than the base so that the log lines carry the correct AbsolutePath.

func (dir *DirINode) Symlink(ctx context.Context, req *fuse.SymlinkRequest) (fs.Node, error) {
	logger.Error("Unsupported Symlink operation.", logger.Fields{Operation: Symlink, Path: dir.AbsolutePath()})
	return nil, syscall.ENOTSUP
}

func (dir *DirINode) Readlink(ctx context.Context, req *fuse.ReadlinkRequest) (string, error) {
	logger.Error("Unsupported Readlink operation.", logger.Fields{Operation: ReadLink, Path: dir.AbsolutePath()})
	return "", syscall.ENOTSUP
}

func (dir *DirINode) Link(ctx context.Context, req *fuse.LinkRequest, old fs.Node) (fs.Node, error) {
	logger.Error("Unsupported Link operation.", logger.Fields{Operation: Link, Path: dir.AbsolutePath()})
	return nil, syscall.ENOTSUP
}

func (dir *DirINode) Fsync(ctx context.Context, req *fuse.FsyncRequest) error {
	logger.Info("Fsync called on Dir ", logger.Fields{Operation: Fsync, Path: dir.AbsolutePath()})
	return nil
}

// ============================================================================
// Helpers below — called by the FUSE entry points above.
// ============================================================================

// renameInt is the shared body for Rename and Rename2; caller must hold srcParent.dirMutex.
func (srcParent *DirINode) renameInt(operationName, oldName, newName string, dstParentDir fs.Node, options hdfs.RenameOptions) error {
	// Reject renames whose destination is a synthetic directory. The kernel can route them
	// here when the source parent is a real *DirINode and the destination is *VirtualDirINode,
	// which does not accept mutations.
	dstDir, ok := dstParentDir.(*DirINode)
	if !ok {
		logger.Warn("Rename rejected: destination parent is a synthetic directory",
			logger.Fields{Operation: operationName, Path: srcParent.AbsolutePathForChild(oldName)})
		return syscall.EPERM
	}

	// Reject renaming a configured virtual-root name. The name is reserved by configuration;
	// allowing the rename would either ENOENT against the backend (no real collision) or
	// silently rename a colliding real entry while leaving the virtual still visible.
	if srcParent.isRoot() {
		if _, isVirtual := srcParent.FileSystem.virtualDirectoryConfigByName(oldName); isVirtual {
			logger.Warn("Rename rejected: source name is a configured virtual root",
				logger.Fields{Operation: operationName, Path: srcParent.AbsolutePathForChild(oldName)})
			return syscall.EPERM
		}
	}

	oldPath := srcParent.AbsolutePathForChild(oldName)
	newPath := dstDir.AbsolutePathForChild(newName)
	if err := srcParent.FileSystem.checkPathChangeAllowed(operationName, oldPath); err != nil {
		return err
	}
	if err := srcParent.FileSystem.checkPathChangeAllowed(operationName, newPath); err != nil {
		return err
	}
	if err := dstDir.checkNewName(operationName, newName); err != nil {
		return err
	}
	logger.Debug("Renaming", logger.Fields{Operation: operationName, From: oldPath, To: newPath})

	// Inspect local caches only — do not stat the backend before the rename. The backend
	// validates src existence as part of the rename RPC, and a pre-rename Lookup risks a
	// false negative if a stale negative-cache entry exists for oldName.
	defer srcParent.startChange(oldName)()
	defer dstDir.startChange(newName)()
	srcInode := srcParent.getChildInode(operationName, oldName)
	dstInode := dstDir.getChildInode(operationName, newName)

	moved, _ := srcInode.(*FileINode)
	if moved != nil && moved.changedHere.Load() && moved.lockForUnlink() {
		defer moved.unlockData() // a close of it ends before the rename, or starts under the new name
	}
	replaced, _ := dstInode.(*FileINode)
	if srcInode == dstInode {
		replaced = nil // one file under both names
	}
	replacedLocked := replaced != nil && replaced.lockForUnlink()
	if replacedLocked {
		defer replaced.unlockData()
	}
	for _, file := range []*FileINode{moved, replaced} {
		if file != nil {
			file.nameMutex.Lock()
			defer file.nameMutex.Unlock()
		}
	}
	if folder, ok := srcInode.(*DirINode); ok {
		folder.moveMutex.Lock()
		defer folder.moveMutex.Unlock()
	}
	if err := srcParent.FileSystem.getDFSConnector().Rename2(oldPath, newPath, options); err != nil && !srcParent.hasMoved(srcInode, oldPath, newPath) {
		logger.Error("Rename failed at the backend", logger.Fields{Operation: operationName, From: oldPath, To: newPath, Error: err})
		return err
	}
	srcParent.entriesChanged.Store(true)
	dstDir.entriesChanged.Store(true)
	if replaced != nil {
		replaced.unlink(replacedLocked)
	}

	if StagingCache != nil {
		StagingCache.Rename(oldPath, newPath)
	}

	// Source side: oldName no longer exists at srcParent.
	if srcInode != nil {
		// Not removeChildInode: the node lives on under its new name.
		srcParent.removeChildIfSame(oldName, srcInode)
	}
	srcParent.addNegativeCacheEntry(oldName)

	// Destination side: newName now exists at dstDir.
	if dstInode != nil {
		dstDir.removeChildInode(Rename, newName)
	}
	dstDir.removeNegativeCacheEntry(newName)

	// Re-parent the cached inode if we had one. Type switches fall through silently for
	// nil srcInode and for *VirtualDirINode (never the src of a real rename — VirtualDirINode.Rename
	// would have intercepted before reaching this function).
	if fnode, ok := srcInode.(*FileINode); ok {
		logger.Trace("Rename src is file", logger.Fields{Operation: operationName, From: oldPath, To: newPath})
		fnode.move(dstDir, newName)
		srcParent.FileSystem.tracker.moved(&fnode.trackedNode, &dstDir.baseDirNode, newName)
		dstDir.adoptChildInode(Rename, newName, fnode)
	}

	if dnode, ok := srcInode.(*DirINode); ok {
		logger.Trace("Rename src is dir", logger.Fields{Operation: operationName, From: oldPath, To: newPath})
		dnode.move(dstDir, newName)
		srcParent.FileSystem.tracker.moved(&dnode.trackedNode, &dstDir.baseDirNode, newName)
		dstDir.adoptChildInode(Rename, newName, dnode)
	}
	// A source the kernel does not hold can expire during the backend call,
	// and the worker then detaches it from the old parent only.
	if srcInode != nil && nodeIsDead(srcInode) {
		dstDir.removeChildIfSame(newName, srcInode)
	}

	logger.Info("Renamed", logger.Fields{Operation: operationName, From: oldPath, To: newPath})
	return nil
}

// hasMoved reports whether HopsFS has node at newPath and nothing at oldPath, after a rename that failed:
// HopsFS can have made the change, and its answer was lost. With a file at oldPath another client may have
// moved node before, and HopsFS refused this rename.
func (dir *DirINode) hasMoved(node fs.Node, oldPath, newPath string) bool {
	attrs, ok := nodeAttrs(node)
	if !ok || attrs.FileID == 0 || oldPath == newPath {
		return false
	}
	now, err := dir.FileSystem.getDFSConnector().Stat(newPath)
	if err != nil || now.FileID != attrs.FileID {
		return false
	}
	_, err = dir.FileSystem.getDFSConnector().Stat(oldPath)
	return err == syscall.ENOENT
}

// isGone reports whether HopsFS has nothing at absPath, after a delete that failed with failure. Another
// file there tells nothing: HopsFS can have refused the delete, and the open file's close still lands.
func (dir *DirINode) isGone(absPath string, failure error) bool {
	if failure != syscall.ENOENT {
		_, failure = dir.FileSystem.getDFSConnector().Stat(absPath)
	}
	return failure == syscall.ENOENT
}

// refreshRootAttrs gives the mount root the owner, group, mode and times of SrcDir,
// keeping the root's inode number and empty name.
func (dir *DirINode) refreshRootAttrs() error {
	attrs, err := dir.FileSystem.getDFSConnector().Stat(dir.FileSystem.SrcDir)
	if err != nil {
		logger.Warn("Stat of the mounted directory failed", logger.Fields{Operation: GetattrDir, Path: dir.FileSystem.SrcDir, Error: err})
		return err
	}
	if attrs.Expires.IsZero() {
		attrs.Expires = dir.FileSystem.Clock.Now().Add(CacheAttrsTimeDuration)
	}
	dir.updateAttrs(func(cur *Attrs) {
		attrs.Name = cur.Name
		attrs.Inode = cur.Inode
		*cur = attrs
	})
	return nil
}

// statInodeInHopsFS performs a backend Stat for a named child and caches the result.
func (dir *DirINode) statInodeInHopsFS(operation, name string, attrs *Attrs) (fs.Node, error) {
	before := dir.getChildInode(operation, name)
	a, err := dir.FileSystem.getDFSConnector().Stat(path.Join(dir.AbsolutePath(), name))
	if err != nil {
		logger.Info("Stat failed on backend", logger.Fields{Operation: operation, Path: path.Join(dir.AbsolutePath(), name), Error: err})
		if before != nil { // a file that got its name back since stays: see stagingForWrite
			dir.removeAndRetire(name, before)
		}
		if err == syscall.ENOENT {
			dir.addNegativeCacheEntry(name)
		}
		return nil, err
	}
	*attrs = a

	inode := dir.addOrUpdateChildInodeAttrs(operation, name, *attrs)
	logger.Info("Stat successful on backend", logger.Fields{Operation: operation, Path: path.Join(dir.AbsolutePath(), name), FileSize: attrs.Size,
		IsDir: attrs.Mode.IsDir(), IsRegular: attrs.Mode.IsRegular()})
	return inode, nil
}

// addOrUpdateChildInodeAttrs caches a child inode under name, for a request
// that hands the node to the kernel. New children are wired with dir as their
// parent so AbsolutePath() walks up through the real-tree type.
func (dir *DirINode) addOrUpdateChildInodeAttrs(operation, name string, attrs Attrs) fs.Node {
	return dir.addOrUpdateChild(dir, name, attrs, false)
}

// discardChild drops a node this request created but will not return.
func (dir *DirINode) discardChild(name string, file *FileINode) {
	dir.removeChildIfSame(name, file)
	dir.FileSystem.tracker.retire(&file.trackedNode)
}

func (dir *DirINode) Register() bool {
	return dir.FileSystem.tracker.register(&dir.trackedNode, true)
}

func (dir *DirINode) Unregister() {
	dir.FileSystem.tracker.unregister(&dir.trackedNode, true)
}
