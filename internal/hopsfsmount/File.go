// Copyright (c) Microsoft. All rights reserved.
// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"golang.org/x/net/context"
	"golang.org/x/sys/unix"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Lock weight ordering (must be followed to avoid deadlocks):
//
//	dataMutex       (weight 3) - serializes I/O operations (read/write/truncate/flush)
//	fileMutex       (weight 2) - serializes Open, Attr and metadata Setattr requests
//	fileHandleMutex (weight 1) - protects activeHandles and fileProxy lifecycle
//	pathMutex       (weight 1) - keeps the file's path and HopsFS in step (rename, flush)
//	attrMu          (weight 0) - protects the cached Attrs and parent (attrCache)
//
// Rule: A goroutine holding a lock can only acquire locks with LOWER weight.
// Note: dataMutex and fileMutex are independent (never nested with each other).
//
// Valid lock acquisitions:
//   - dataMutex (3) → fileHandleMutex (1)
//   - dataMutex (3) → pathMutex (1)
//   - a directory's dirMutex → pathMutex (1)
//   - fileMutex (2) → fileHandleMutex (1)
//   - any lock, a directory's included → attrMu (0)
//   - Any lock alone
//
// INVALID (will cause deadlock):
//   - fileHandleMutex (1) → dataMutex (3)
//   - fileHandleMutex (1) → fileMutex (2)
//   - pathMutex (1) → any lock but attrMu, fileHandleMutex included
//   - dataMutex (3) → fileMutex (2) or vice versa
//   - attrMu (0) → any lock
type FileINode struct {
	FileSystem *FileSystem // pointer to the FieSystem which owns this file
	attrCache              // cached attributes and parent directory

	activeHandles    []*FileHandle // list of opened file handles
	fileMutex        sync.Mutex    // serializes Open, Attr and metadata Setattr requests
	fileProxy        FileProxy     // file proxy. Could be LocalRWFileProxy or RemoteFileProxy
	fileHandleMutex  sync.Mutex    // mutex for activeHandles slice and fileProxy lifecycle
	dataMutex        sync.Mutex    // mutex for all I/O operations (read/write/truncate/flush) and isDirty flag
	isDirty          bool          // tracks if file has unflushed writes (protected by dataMutex)
	pendingDFSWriter HdfsWriter    // Writer from initial create, reused on first flush to avoid redundant Remove+Recreate
	trackedNode

	// HopsFS file id of the file the staging copy belongs to, 0 when unknown. Kept apart from the
	// cached Attrs.Inode, which a lookup or listing overwrites with whatever file has the name now.
	stagedFileID atomic.Uint64
	// The name was deleted, or given to another file by a rename, through this mount while a
	// handle was open (HABLE-465). The staging copy stays usable through the open handles and is
	// never uploaded or cached, as on a local filesystem. Cleared when the last handle closes.
	unlinked atomic.Bool
	// The last check found the path gone or naming another HopsFS file, changed by another
	// client: the staging copy was not uploaded and is not cached. Every flush of changes checks
	// again. Cleared when the last handle closes.
	nameLost atomic.Bool
	// A flush removed the path, or may have (the answer was lost), and has not created the file
	// again since, so the path being absent does not mean another client deleted it. Protected
	// by dataMutex.
	removedForFlush bool
	// Held by a rename of this file through the mount from its HopsFS call until the node has
	// its new name, and by a flush while it checks, removes and creates the path, so that a flush
	// never uses a path HopsFS no longer has for the file. Never held during an upload. A rename
	// of a folder above the file does not take it.
	pathMutex sync.Mutex

	readAccessCheckedPath string    // path the last passed checkReadAccess was for (protected by fileMutex)
	readAccessCheckedAt   time.Time // when it passed (protected by fileMutex)
}

// Verify that *File implements necesary FUSE interfaces
var _ fs.Node = (*FileINode)(nil)
var _ fs.NodeOpener = (*FileINode)(nil)
var _ fs.NodeFsyncer = (*FileINode)(nil)
var _ fs.NodeSetattrer = (*FileINode)(nil)
var _ fs.NodeRegistrar = (*FileINode)(nil)

// Retuns absolute path of the file in HDFS namespace
func (file *FileINode) AbsolutePath() string {
	name, parent := file.nameAndParent()
	return path.Join(parent.AbsolutePath(), name)
}

// Responds to the FUSE file attribute request
// Lock order: fileMutex (2) → fileHandleMutex (1)
func (file *FileINode) Attr(ctx context.Context, a *fuse.Attr) error {
	file.lockFile()
	defer file.unlockFile()

	// Check fileProxy under fileHandleMutex to avoid race with closeStaging()
	file.lockFileHandles()
	lrwfp, hasLocalProxy := file.fileProxy.(*LocalRWFileProxy)
	if hasLocalProxy {
		// Keep lock held while we stat to prevent close race
		fileInfo, err := lrwfp.localFile.Stat()
		file.unlockFileHandles()
		if err != nil {
			logger.Warn("stat failed on staging file", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), Error: err})
			return err
		}
		file.updateAttrs(func(attrs *Attrs) {
			attrs.Size = uint64(fileInfo.Size())
			attrs.Mtime = fileInfo.ModTime()
		})
		attrs := file.attrs()
		return attrs.ConvertAttrToFuse(a)
	}
	file.unlockFileHandles()

	// No local proxy - use cache or fetch from backend
	if file.FileSystem.Clock.Now().After(file.attrs().Expires) {
		err := refreshAttrsFromParent(&file.attrCache, file, GetattrFile)
		if err != nil {
			if err == syscall.ENOENT {
				// A file this mount knew has gone from the backend: the one
				// ENOENT on a known file, so it is logged at the default level.
				logger.Warn("Known file not found on backend", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), Error: err})
			}
			return err
		}
	} else {
		cached := file.attrs()
		logger.Info("Stat successful. Returning from Cache ", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), FileSize: cached.Size, IsDir: cached.Mode.IsDir(), IsRegular: cached.Mode.IsRegular()})
	}
	attrs := file.attrs()
	return attrs.ConvertAttrToFuse(a)
}

// Responds to the FUSE file open request (creates new file handle)
// Lock order: fileMutex (2) → fileHandleMutex (1) via NewFileHandle
func (file *FileINode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fs.Handle, error) {
	file.lockFile()
	defer file.unlockFile()

	logger.Debug("Opening file", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size})
	handle, err := file.NewFileHandle(true, req.Flags)
	if err != nil {
		logger.Error("Opening file failed", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size, Error: err})
		return nil, err
	}

	// if page cache is not enabled then read directly from HopsFS
	if !EnablePageCache {
		resp.Flags = fuse.OpenDirectIO
	}

	resp.Handle = fuse.HandleID(handle.fhID)

	// Note: handle is already added to activeHandles inside NewFileHandle
	return handle, nil
}

// Unregisters an opened file handle
// Lock order: fileHandleMutex (1) alone
// Called from Release which holds dataMutex (3), so order is: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) RemoveHandle(handle *FileHandle) {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	for i, h := range file.activeHandles {
		if h == handle {
			file.activeHandles = append(file.activeHandles[:i], file.activeHandles[i+1:]...)
			break
		}
	}

	//close the staging file if it is the last handle
	if len(file.activeHandles) == 0 {
		file.closeStaging()
	} else {
		logger.Trace("Staging file is not closed.", file.logInfo(logger.Fields{Operation: Close}))
	}
}

// close staging file
// Called with fileHandleMutex held by RemoveHandle()
// Note: pendingDFSWriter is not closed here: Flush closes it, or Release when
// no Flush did.
func (file *FileINode) closeStaging() {
	if file.fileProxy != nil { // if not already closed
		cached := false
		// If caching is enabled and this is a LocalRWFileProxy, add to cache
		if lrwfp, ok := file.fileProxy.(*LocalRWFileProxy); ok && StagingCache != nil && !file.unlinked.Load() && !file.nameLost.Load() {
			stat, statErr := lrwfp.localFile.Stat()
			localPath := lrwfp.localFile.Name()
			if statErr == nil && localPath != "" {
				StagingCache.Put(file.AbsolutePath(), lrwfp.localFile, stat.Size(), file.attrs().Mtime, file.stagedFileID.Load())
				cached = true
			}
		}

		if !cached {
			err := file.fileProxy.Close()
			if err != nil {
				logger.Error("Failed to close staging file", file.logInfo(logger.Fields{Operation: Close, Error: err}))
			}
		}
		file.fileProxy = nil
		if file.nameLost.Load() {
			// The changes a flush refused with ESTALE end with the last handle. Left dirty, the
			// next open of this node would upload the copy it loads. Release holds dataMutex.
			file.isDirty = false
		}
		file.stagedFileID.Store(0)
		file.unlinked.Store(false)
		file.nameLost.Store(false)
		file.removedForFlush = false
		// Note: isDirty is otherwise only cleared by a successful flush (which holds dataMutex)
		logger.Info("Staging file is closed", file.logInfo(logger.Fields{Operation: Close}))
	}
}

// Marks file as dirty (has unflushed writes)
// Must be called with dataMutex held
func (file *FileINode) markDirty() {
	file.isDirty = true
}

// Flushes file to DFS if dirty
// Lock order: dataMutex (3) held by caller → fileHandleMutex (1) via flushAttempt
func (file *FileINode) flushToDFS(operation string) error {
	if file.unlinked.Load() {
		file.isDirty = false
		return nil
	}
	// Check dirty flag (already protected by dataMutex held by caller)
	if !file.isDirty {
		// If there's a pending writer from file creation (e.g. touch or empty file),
		// close it synchronously here in Flush (not in async Release) to ensure the
		// file is complete in HDFS before any subsequent rename/read operations.
		if file.pendingDFSWriter != nil {
			err := file.pendingDFSWriter.Close()
			file.pendingDFSWriter = nil
			if err != nil {
				if file.hasLostName(operation) {
					return syscall.ESTALE
				}
				logger.Error("Failed to close pending DFS writer during flush", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				return err
			}
		}
		logger.Info("Upload to DFS. Ignoring request as no data has changed", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}

	logger.Debug("Uploading to DFS", file.logInfo(logger.Fields{Operation: operation}))
	defer file.InvalidateMetadataCache()

	op := file.FileSystem.RetryPolicy.StartOperation()
	for {
		logger.Debug("Flush Attempt", file.logInfo(logger.Fields{Operation: operation}))
		err := file.flushAttempt(operation)
		logger.Debug("Flush Attempt completed", file.logInfo(logger.Fields{Operation: operation}))
		if err == errNameLost {
			if file.unlinked.Load() {
				file.isDirty = false
				return nil
			}
			return syscall.ESTALE
		}
		if err == io.EOF || IsSuccessOrNonRetriableError(err) || !op.ShouldRetry("Flush() %s", err) {
			if err == nil {
				// Clear dirty flag on success (protected by dataMutex)
				file.isDirty = false
			}
			return err
		}
		// Reconnect and try again, unless the namenode answered over a healthy
		// connection with a subtree lock: closing the shared client then only
		// cuts the connection under every open reader.
		if needsReconnect(err) {
			file.FileSystem.getDFSConnector().Close()
		}
		logger.Warn("Failed to copy file to DFS", file.logInfo(logger.Fields{Operation: operation}))
	}
}

// errNameLost is flushAttempt's answer when the path no longer names the file the staging copy
// belongs to: the upload was not started, or was given up. flushToDFS turns it into success when
// this mount deleted or replaced the file, and into ESTALE when another client did.
var errNameLost = errors.New("the path no longer names the open file")

// hasLostNameLocked reports whether the path is gone, or names another HopsFS file than the one
// the staging copy belongs to, and records the answer in nameLost. A path that is absent after
// the flush's own remove is not lost, and absent then tells the flush that nothing is left to
// remove; a file found there is lost, whoever made it. With no known file id it reports false.
// A stat that fails for another reason than a missing path is returned and nothing is recorded.
//
// A rename of a folder above the file through this mount is not excluded: HopsFS has the new
// path before the folder's node does, and a check in between reports the name lost.
// Caller holds dataMutex and pathMutex.
func (file *FileINode) hasLostNameLocked(operation string) (lost bool, absent bool, err error) {
	id := file.stagedFileID.Load()
	if id == 0 {
		return false, false, nil
	}
	current, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
	if err != nil && err != syscall.ENOENT {
		return false, false, err
	}
	// An id of 0 is a namenode that sent none: nothing to compare with.
	if (err == nil && (current.Inode == id || current.Inode == 0)) || (err != nil && file.removedForFlush) {
		file.nameLost.Store(false)
		return false, err != nil, nil
	}
	found := "no file"
	if err == nil {
		found = fmt.Sprintf("file id %d", current.Inode)
	}
	logger.Warn(fmt.Sprintf("The path no longer names the open file (file id %d, found %s). Its changes are not uploaded", id, found),
		file.logInfo(logger.Fields{Operation: operation}))
	file.nameLost.Store(true)
	return true, false, nil
}

// hasLostName is hasLostNameLocked for a caller that holds dataMutex only. A failed stat counts
// as not lost.
func (file *FileINode) hasLostName(operation string) bool {
	file.pathMutex.Lock()
	defer file.pathMutex.Unlock()
	lost, _, _ := file.hasLostNameLocked(operation)
	return lost
}

// recreateForFlush removes the file and creates it again, empty, for the flush to upload into.
// It returns errNameLost, with nothing removed, when the path no longer names the file the
// staging copy belongs to. Caller holds dataMutex.
func (file *FileINode) recreateForFlush(operation string) (HdfsWriter, error) {
	file.pathMutex.Lock()
	defer file.pathMutex.Unlock()

	lost, absent, err := file.hasLostNameLocked(operation)
	if lost {
		return nil, errNameLost
	}
	if err != nil {
		return nil, err
	}
	if !absent {
		err = removeOnce(file.FileSystem.getDFSConnector(), file.AbsolutePath())
		if err == syscall.ENOENT {
			logger.Warn("The file was deleted by another client during flush. Its changes are not uploaded", file.logInfo(logger.Fields{Operation: operation}))
			file.nameLost.Store(true)
			return nil, errNameLost
		}
		// The path is the flush's to create again once its remove was carried out, or may
		// have been: an answer lost with its connection does not tell. A refusal by the
		// namenode leaves the file, and whoever removes it after that is another client.
		file.removedForFlush = err == nil || (!isNonRetriableError(err) && needsReconnect(err))
		if err != nil {
			// The next attempt checks again which file the path holds before it removes.
			logger.Warn("Unable to delete the file during flush.", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return nil, err
		}
	}

	cached := file.attrs()
	// Without overwrite: a file that appeared since the remove is another client's.
	w, err := file.FileSystem.getDFSConnector().CreateFileWithGroup(file.AbsolutePath(), cached.Mode, false, cached.DFSGroupName)
	if err == syscall.EEXIST {
		if lost, _, _ := file.hasLostNameLocked(operation); lost {
			return nil, errNameLost
		}
	}
	if err != nil {
		logger.Error("Error creating file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	file.stagedFileID.Store(fileIDOf(w))
	file.removedForFlush = false
	return w, nil
}

// removeOnce removes path without the retries of FaultTolerantHdfsAccessor: a retry after a
// remove whose answer was lost would remove whatever another client put there since. The flush
// retries itself, after checking again which file the path holds.
func removeOnce(accessor HdfsAccessor, path string) error {
	if faultTolerant, ok := accessor.(*FaultTolerantHdfsAccessor); ok {
		return faultTolerant.Impl.Remove(path)
	}
	return accessor.Remove(path)
}

// fileIDOf returns the HopsFS file id of a reader or writer the accessor made, 0 when it has none.
func fileIDOf(readerOrWriter any) uint64 {
	if identified, ok := readerOrWriter.(interface{ FileId() uint64 }); ok {
		return identified.FileId()
	}
	return 0
}

// Single flush attempt to DFS
// Lock order: dataMutex (3) held by caller → fileHandleMutex (1)
func (file *FileINode) flushAttempt(operation string) error {
	file.lockFileHandles()
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	if !ok {
		file.unlockFileHandles()
		// Not a local RW proxy, nothing to flush
		return nil
	}
	file.unlockFileHandles()

	// If we have a pending writer from initial file creation, reuse it directly.
	// This avoids the redundant Close+Remove+Recreate cycle for new files.
	var w HdfsWriter
	if file.pendingDFSWriter != nil {
		w = file.pendingDFSWriter
		file.pendingDFSWriter = nil
		logger.Info("Reusing pending DFS writer from file creation", file.logInfo(logger.Fields{Operation: operation}))
	} else {
		// Retry path or subsequent flush: delete the file and recreate.
		// We cannot rely on the overwrite functionality of CreateFile API.
		// For example if the file has permission set to 444 then we can not overwrite it.
		var err error
		if w, err = file.recreateForFlush(operation); err != nil {
			return err
		}
	}

	//open the file for reading and upload to DFS
	err := lrwfp.SeekToStart()
	if err != nil {
		logger.Error("Unable to seek to the beginning of the temp file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}

	uploadStartTime := time.Now()
	written := uint64(0)
	b := make([]byte, 65536) // Allocate buffer once and reuse
	for {
		nr, err := lrwfp.Read(b)
		if err != nil && err != io.EOF {
			logger.Error("Failed to read from staging file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return err
		}

		if nr > 0 {
			nw, err := w.Write(b[:nr])
			if err != nil {
				logger.Error("Failed to write to DFS.", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				closeErr := w.Close()
				if closeErr != nil {
					logger.Error("Failed to write to DFS. Close failed", file.logInfo(logger.Fields{Operation: operation, Error: closeErr}))
				}
				if file.hasLostName(operation) {
					return errNameLost
				}
				return err
			}

			if nr != nw {
				logger.Error(fmt.Sprintf("Incorrect bytes read/written. Bytes reads %d, %d", nr, nw),
					file.logInfo(logger.Fields{Operation: operation, Error: err}))
				w.Close()
				return syscall.EIO
			}

			written += uint64(nw)
		}

		if err != nil && err == io.EOF {
			break
		}
	}

	err = w.Close()
	if err != nil {
		logger.Error("Failed to close file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		if file.hasLostName(operation) {
			return errNameLost
		}
		return err
	}

	uploadDuration := time.Since(uploadStartTime)
	throughputMBps := float64(written) / 1024 / 1024 / uploadDuration.Seconds()
	logger.Info(fmt.Sprintf("Uploaded to DFS in %v (%.2f MB/s)", uploadDuration, throughputMBps),
		file.logInfo(logger.Fields{Operation: operation, Bytes: written}))

	file.updateAttrs(func(attrs *Attrs) { attrs.Size = written })

	// Stat the file to get the server-assigned mtime after upload
	// This is needed for cache validation on subsequent reads
	if StagingCache != nil {
		upstreamInfo, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
		if err != nil {
			logger.Warn("Failed to stat file after upload, mtime may be stale", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		} else if id := file.stagedFileID.Load(); id != 0 && upstreamInfo.Inode != id {
			// Replaced since the upload: these are not the attributes of the staging copy.
			file.nameLost.Store(true)
		} else {
			file.updateAttrs(func(attrs *Attrs) {
				attrs.Mtime = upstreamInfo.Mtime
				attrs.Size = upstreamInfo.Size
			})
		}
	}

	return nil
}

// Responds to the FUSE Fsync request
// Lock order: dataMutex (3) → fileHandleMutex (1) via flushToDFS
func (file *FileINode) Fsync(ctx context.Context, req *fuse.FsyncRequest) error {
	// If delaySyncUntilClose is enabled, skip fsync until file close
	if file.FileSystem.DelaySyncUntilClose {
		logger.Debug("Fsync deferred until close", file.logInfo(logger.Fields{Operation: Fsync}))
		return nil
	}

	logger.Info("Fsync file", file.logInfo(logger.Fields{Operation: Fsync}))
	file.lockData()
	defer file.unlockData()
	return file.flushToDFS(Fsync)
}

// Invalidates metadata cache, so next ls or stat gives up-to-date file attributes
func (file *FileINode) InvalidateMetadataCache() {
	logger.Debug("InvalidateMetadataCache ", file.logInfo(logger.Fields{}))
	expired := file.FileSystem.Clock.Now().Add(-1 * time.Second)
	file.updateAttrs(func(attrs *Attrs) { attrs.Expires = expired })
}

// Responds on FUSE Chmod request
// Lock order: fileHandleMutex (1) alone for size change, fileMutex (2) alone for other attrs
func (file *FileINode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	logger.Debug("Setattr request received: ", logger.Fields{Operation: Setattr})

	if req.Valid.Size() {
		// Take a snapshot of handles and release lock before dispatching
		// This avoids deadlock when handle methods call upgradeHandleForWriting()
		file.lockFileHandles()
		handles := make([]*FileHandle, len(file.activeHandles))
		copy(handles, file.activeHandles)
		file.unlockFileHandles()

		logger.Info(fmt.Sprintf("Dispatching truncate request to all open handles: %d", len(handles)), logger.Fields{Operation: Setattr})
		var err_out error = nil
		for _, handle := range handles {
			err := handle.Truncate(int64(req.Size))
			if err != nil {
				err_out = err
			}
			resp.Attr.Size = req.Size
			file.updateAttrs(func(attrs *Attrs) { attrs.Size = req.Size })
		}
		return err_out
	}

	// For other setattr operations, use fileMutex to protect metadata
	file.lockFile()
	defer file.unlockFile()

	path := file.AbsolutePath()

	if req.Valid.Mode() {
		if err := ChmodOp(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
			return err
		}
	}

	if req.Valid.Uid() || req.Valid.Gid() {
		if err := SetAttrChownOp(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
			return err
		}
	}

	if err := UpdateTS(&file.attrCache, file.FileSystem, path, req, resp); err != nil {
		return err
	}

	return nil
}

func (file *FileINode) Register() bool {
	return file.FileSystem.tracker.register(&file.trackedNode, false)
}

func (file *FileINode) Unregister() {
	file.FileSystem.tracker.unregister(&file.trackedNode, false)
}

// Lock order: fileHandleMutex (1) alone
func (file *FileINode) countActiveHandles() int {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	return len(file.activeHandles)
}

// inUse reports whether the file has an open handle or is being opened or
// closed right now. It never waits: an open holds fileHandleMutex for the
// length of a download.
func (file *FileINode) inUse() bool {
	if !file.fileHandleMutex.TryLock() {
		return true
	}
	defer file.fileHandleMutex.Unlock()
	return len(file.activeHandles) > 0
}

func (file *FileINode) createStagingFile(operation string, existsInDFS bool) (*os.File, error) {
	if file.fileProxy != nil {
		return nil, nil // there is already an active handle.
	}

	//create staging file
	absPath := file.AbsolutePath()
	if !existsInDFS { // it  is a new file so create it in the DFS
		cached := file.attrs()
		w, err := file.FileSystem.getDFSConnector().CreateFileWithGroup(absPath, ComputePermissions(cached.Mode), false, cached.DFSGroupName)
		if err != nil {
			logger.Error("Failed to create file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return nil, err
		}
		// Save the writer for reuse during first flush, avoiding the redundant
		// Close+Remove+Recreate cycle. The writer will be used in flushAttempt().
		file.pendingDFSWriter = w
		file.stagedFileID.Store(fileIDOf(w))
		logger.Info("Created file in DFS with group (writer kept open)", file.logInfo(logger.Fields{Operation: operation, Group: cached.DFSGroupName}))
	} else {
		// Request to write to existing file - stat to verify it exists and get metadata.
		// The error is passed through: only a backend "not found" is ENOENT, a
		// NameNode or connection failure stays EIO, so the application does not
		// take a transient failure for a missing file.
		upstreamInfo, err := file.FileSystem.getDFSConnector().Stat(absPath)
		if err != nil {
			logger.Error("Failed to stat file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
			return nil, err
		}

		// Check if we have a valid cached staging file for this path
		if StagingCache != nil {
			if localFile, ok := StagingCache.Get(absPath, int64(upstreamInfo.Size), upstreamInfo.Mtime, upstreamInfo.Inode); ok {
				logger.Debug("Using cached staging file", file.logInfo(logger.Fields{Operation: operation}))
				file.stagedFileID.Store(upstreamInfo.Inode)
				return localFile, nil
			}
		}
	}

	return file.newStagingFile(operation, existsInDFS)
}

// newStagingFile creates an unlinked staging file and optionally downloads content from DFS.
func (file *FileINode) newStagingFile(operation string, download bool) (*os.File, error) {
	stagingFile, err := os.CreateTemp(StagingDir, "stage")
	if err != nil {
		logger.Error("Failed to create staging file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	// Unlink the file immediately - the handle remains valid but the file is not visible on disk.
	os.Remove(stagingFile.Name())

	if download {
		if err := file.downloadToStaging(stagingFile, operation); err != nil {
			stagingFile.Close()
			return nil, err
		}

		if _, err := stagingFile.Seek(0, 0); err != nil {
			stagingFile.Close()
			return nil, err
		}
	}

	logger.Info("Created staging file", file.logInfo(logger.Fields{Operation: operation, TmpFile: stagingFile.Name()}))
	return stagingFile, nil
}

func (file *FileINode) downloadToStaging(stagingFile *os.File, operation string) error {
	absPath := file.AbsolutePath()

	reader, err := file.FileSystem.getDFSConnector().OpenRead(absPath)
	if err != nil {
		logger.Error("Failed to open file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}
	defer reader.Close()
	file.stagedFileID.Store(fileIDOf(reader))

	nc, err := io.Copy(stagingFile, reader)
	if err != nil {
		logger.Error(
			"Failed to copy content to staging file",
			file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}
	logger.Info(
		fmt.Sprintf("Downloaded a copy to staging dir. %d bytes copied", nc),
		file.logInfo(logger.Fields{Operation: operation}))
	return nil
}

// NewFileHandle creates new file handle
// Lock order: fileHandleMutex (1) alone
// Called from Open which holds fileMutex (2), so order is: fileMutex (2) → fileHandleMutex (1)
func (file *FileINode) NewFileHandle(existsInDFS bool, flags fuse.OpenFlags) (*FileHandle, error) {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	fh := &FileHandle{File: file, fileFlags: flags, fhID: rand.Uint64()}
	operation := Create
	if existsInDFS {
		operation = Open
	}
	if file.fileProxy == nil {
		// A first handle takes whatever the path names now, also on a node that was deleted
		// with no handle open and that the kernel still held.
		file.unlinked.Store(false)
	}

	if operation == Create {
		// there must be no existing file handles for create operation
		if file.fileProxy != nil {
			logger.Panic("Unexpected file state during creation", file.logInfo(logger.Fields{Flags: flags}))
		}
		if err := file.checkDiskSpace(); err != nil {
			return nil, err
		}
		stagingFile, err := file.createStagingFile(operation, existsInDFS)
		if err != nil {
			return nil, err
		}
		fh.File.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
		logger.Info("Opened file, RW handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
	} else {
		readable := !flags.IsWriteOnly()
		if file.fileProxy != nil {
			if readable {
				if err := file.checkReadAccess(file.AbsolutePath()); err != nil {
					return nil, err
				}
			}
			fh.File.fileProxy = file.fileProxy
			logger.Info("Opened file, Returning existing handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
		} else {
			absPath := file.AbsolutePath()

			// Try to get from cache or download to cache
			if StagingCache != nil {
				localFile, err := StagingCache.GetOrLoad(file, operation, readable)
				if err != nil {
					return nil, err
				}
				if localFile != nil {
					fh.File.fileProxy = &LocalRWFileProxy{localFile: localFile, file: file}
				}
			}

			// If no local file proxy was set, open from HopsFS in RO mode
			if fh.File.fileProxy == nil {
				reader, err := file.FileSystem.getDFSConnector().OpenRead(absPath)
				if err != nil {
					logger.Warn(
						"Opening file failed",
						fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags, Error: err}),
					)
					return nil, err
				}
				fh.File.fileProxy = &RemoteROFileProxy{hdfsReader: reader, file: file}
				logger.Info("Opened file, RO handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
			}
		}
	}

	// Add handle to activeHandles while still holding fileHandleMutex to prevent race condition.
	// Without this, there's a window between NewFileHandle returning and AddHandle being called
	// where another handle's Release could call closeStaging() (setting fileProxy=nil) because
	// activeHandles appears empty.
	file.activeHandles = append(file.activeHandles, fh)

	return fh, nil
}

// checkReadAccess asks the namenode whether the connection user may read absPath, unless
// that already passed for the same path within the attr TTL. Read opens that may be served
// without a namenode read call it: NewFileHandle before sharing an open proxy, and
// StagingFileCache.GetOrLoad when the cache holds the file (HOPSFS-432). A denial is EPERM.
// Caller holds fileMutex.
func (file *FileINode) checkReadAccess(absPath string) error {
	now := file.FileSystem.Clock.Now()
	if file.readAccessCheckedPath == absPath && now.Before(file.readAccessCheckedAt.Add(CacheAttrsTimeDuration)) {
		return nil
	}
	if err := file.FileSystem.getDFSConnector().CheckAccess(absPath, 0o4); err != nil {
		logger.Warn("Read access check failed", logger.Fields{Operation: CheckAccess, Path: absPath, Error: err})
		return err
	}
	file.readAccessCheckedPath = absPath
	file.readAccessCheckedAt = now
	return nil
}

// changes RO file handle to RW
// Lock order: fileHandleMutex (1) alone
// Called from Write/Truncate which hold dataMutex (3), so order is: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) upgradeHandleForWriting(me *FileHandle, operation string) error {
	file.lockFileHandles()
	defer file.unlockFileHandles()

	var upgrade = false
	if _, ok := file.fileProxy.(*LocalRWFileProxy); ok {
		upgrade = false
	} else if _, ok := file.fileProxy.(*RemoteROFileProxy); ok {
		upgrade = true
	} else {
		logger.Panic("Unrecognized remote file proxy", nil)
	}

	if !upgrade {
		return nil
	} else {

		logger.Info(fmt.Sprintf("Upgrading file handle for writing. Active handles %d", len(file.activeHandles)), file.logInfo(logger.Fields{Operation: operation}))

		// No need to lock other handles - they're all blocked by the same dataMutex
		// that the caller (Write/Truncate) already holds

		remoteROFileProxy, _ := file.fileProxy.(*RemoteROFileProxy)
		if err := file.checkDiskSpace(); err != nil {
			return err
		}

		// createStagingFile does nothing while the file has a proxy. The read
		// only one is shared by every handle of the file, so it is put back if
		// the staging copy cannot be made: the file stays readable and a later
		// write tries the switch again.
		file.fileProxy = nil
		stagingFile, err := file.createStagingFile("Open", true)
		if err != nil {
			file.fileProxy = remoteROFileProxy
			return err
		}

		remoteROFileProxy.hdfsReader.Close() // close this read only handle
		file.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
		logger.Info("Open handle upgrade to support RW ", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}
}

func (file *FileINode) checkDiskSpace() error {
	var stat unix.Statfs_t
	wd, err := os.Getwd()
	if err != nil {
		return err
	}
	unix.Statfs(wd, &stat)
	// Available blocks * size per block = available space in bytes
	bytesAvailable := stat.Bavail * uint64(stat.Bsize)
	if bytesAvailable < 64*1024*1024 {
		return syscall.ENOSPC
	} else {
		return nil
	}
}

func (file *FileINode) logInfo(fields logger.Fields) logger.Fields {
	f := logger.Fields{Path: file.AbsolutePath()}
	for k, e := range fields {
		f[k] = e
	}
	return f
}

func (file *FileINode) lockFileHandles() {
	file.fileHandleMutex.Lock()
}

func (file *FileINode) unlockFileHandles() {
	file.fileHandleMutex.Unlock()
}

func (file *FileINode) lockFile() {
	file.fileMutex.Lock()
}

func (file *FileINode) unlockFile() {
	file.fileMutex.Unlock()
}

func (file *FileINode) lockData() {
	file.dataMutex.Lock()
}

func (file *FileINode) unlockData() {
	file.dataMutex.Unlock()
}
