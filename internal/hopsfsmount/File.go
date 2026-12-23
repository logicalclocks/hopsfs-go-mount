// Copyright (c) Microsoft. All rights reserved.
// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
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
//	attrMu          (weight 0) - protects the cached Attrs and parent (attrCache)
//
// Rule: A goroutine holding a lock can only acquire locks with LOWER weight.
// Note: dataMutex and fileMutex are independent (never nested with each other).
//
// Valid lock acquisitions:
//   - dataMutex (3) → fileHandleMutex (1)
//   - fileMutex (2) → fileHandleMutex (1)
//   - fileHandleMutex (1) → a directory's childrenMutex (leaveFolder, keepName)
//   - dataMutex (3), or a directory's dirMutex → nameMutex → a directory's childrenMutex
//   - nameMutex → the moveMutex of the directories above the file, from the file up (holdPath)
//   - any lock, a directory's included → attrMu (0)
//   - Any lock alone
//
// INVALID (will cause deadlock):
//   - fileHandleMutex (1) → dataMutex (3)
//   - fileHandleMutex (1) → fileMutex (2)
//   - dataMutex (3) → fileMutex (2) or vice versa
//   - attrMu (0) → any lock
type FileINode struct {
	FileSystem *FileSystem // pointer to the FieSystem which owns this file
	attrCache              // cached attributes and parent directory

	activeHandles    []*FileHandle // list of opened file handles
	fileMutex        sync.Mutex    // serializes Open, Attr and metadata Setattr requests
	fileProxy        FileProxy     // file proxy. Could be LocalRWFileProxy or RemoteFileProxy
	fileHandleMutex  sync.Mutex    // mutex for activeHandles slice and fileProxy lifecycle
	newToKernel      atomic.Bool   // an open took another client's file, and the kernel has not asked for its size since
	dataMutex        sync.Mutex    // mutex for all I/O operations (read/write/truncate/flush) and isDirty flag
	nameMutex        sync.Mutex    // held while this mount deletes the file, renames it or renames another one over it, and while an upload makes the file by its name
	isDirty          bool          // tracks if file has unflushed writes (protected by dataMutex)
	changedHere      atomic.Bool   // the staging copy has had writes of this mount since it was last known to be a version on HopsFS
	sharedUntil      time.Time     // until then an open beside another one shares its copy unasked (protected by fileHandleMutex)
	flushes          int           // how many closes and fsyncs have begun (protected by dataMutex)
	setMtime         *time.Time    // time a program set on a file with unflushed writes, stored after the upload (protected by dataMutex)
	toldSize         atomic.Uint64 // the size the kernel was told last
	pendingDFSWriter HdfsWriter    // Writer from initial create, reused on first flush to avoid redundant Remove+Recreate
	loadedBase       *Attrs        // HopsFS status the staged content was loaded from, or landed as; set under fileHandleMutex, but for a failed write, which holds dataMutex
	trackedNode

	// The file's name was deleted, or given to another file by a rename, through this mount. What
	// a handle still open writes stays local: the path may be another file's, so nothing uses it
	// for this one any more. Set once HopsFS has made the change.
	unlinked atomic.Bool

	readAccessCheckedPath string    // path the last passed checkReadAccess was for (protected by fileMutex)
	readAccessCheckedAt   time.Time // when it passed (protected by fileMutex)
	writeAccess           passedCheck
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

// takeLocalSize sets the size to that of the file's local copy, when it has one.
func (file *FileINode) takeLocalSize() (bool, error) {
	// Check fileProxy under fileHandleMutex to avoid race with closeStaging(), and keep it for the stat
	file.lockFileHandles()
	defer file.unlockFileHandles()
	lrwfp, ok := file.fileProxy.(*LocalRWFileProxy)
	if !ok {
		return false, nil
	}
	fileInfo, err := lrwfp.localFile.Stat()
	if err != nil {
		logger.Warn("stat failed on staging file", logger.Fields{Operation: GetattrFile, Path: file.AbsolutePath(), Error: err})
		return true, err
	}
	file.updateAttrs(func(attrs *Attrs) {
		attrs.Size = uint64(fileInfo.Size())
	})
	return true, nil
}

// refreshHeld asks HopsFS about the name of a file that a reader holds, once its attributes are too
// old. The caller holds the folder, so a file that is busy with an open, a stat or a first write
// stays as it is.
func (file *FileINode) refreshHeld(operation string) error {
	if !file.isHeld() || file.unlinked.Load() || !file.FileSystem.Clock.Now().After(file.attrs().Expires) || !file.fileMutex.TryLock() {
		return nil
	}
	defer file.unlockFile()
	return refreshAttrsFromParent(&file.attrCache, file, operation, false)
}

// Responds to the FUSE file attribute request
// Lock order: fileMutex (2) → fileHandleMutex (1)
func (file *FileINode) Attr(ctx context.Context, a *fuse.Attr) error {
	file.lockFile()
	defer file.unlockFile()

	local, err := file.takeLocalSize()
	if err != nil {
		return err
	}
	if local {
		attrs := file.attrs()
		file.toldSize.Store(attrs.Size)
		file.newToKernel.Store(false)
		return attrs.ConvertAttrToFuse(a)
	}

	// No local proxy - use cache or fetch from backend
	if !file.unlinked.Load() && file.FileSystem.Clock.Now().After(file.attrs().Expires) {
		err := refreshAttrsFromParent(&file.attrCache, file, GetattrFile, true)
		if err == nil {
			_, err = file.takeLocalSize() // a first write may have made a copy meanwhile
		}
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
	file.toldSize.Store(attrs.Size)
	file.newToKernel.Store(false)
	return attrs.ConvertAttrToFuse(a)
}

// Responds to the FUSE file open request (creates new file handle)
// Lock order: fileMutex (2) → fileHandleMutex (1) via NewFileHandle
func (file *FileINode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fs.Handle, error) {
	file.lockFile()
	defer file.unlockFile()

	logger.Debug("Opening file", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size})
	if !req.Flags.IsReadOnly() {
		if err := file.checkWriteAccess(); err != nil {
			return nil, err
		}
	}
	handle, err := file.NewFileHandle(true, req.Flags)
	if file.unlinked.Load() && !file.heldBeside(handle) {
		// Deleted between the kernel's lookup and this open: ESTALE has it look the name up again.
		if handle != nil {
			file.RemoveHandle(handle)
		}
		return nil, syscall.ESTALE
	}
	if err != nil {
		logger.Error("Opening file failed", logger.Fields{Operation: Open, Path: file.AbsolutePath(), Flags: req.Flags, FileSize: file.attrs().Size, Error: err})
		return nil, err
	}

	// if page cache is not enabled then read directly from HopsFS
	if !EnablePageCache {
		resp.Flags = fuse.OpenDirectIO
	}
	if size := file.attrs().Size; size != file.toldSize.Load() && file.FileSystem.invalidateAttr != nil {
		// Another client has changed the file since the kernel asked. A program reads as many bytes as
		// fstat gives, and with the page cache the kernel cuts a read at the size it knows.
		if err := file.FileSystem.invalidateAttr(file); err != nil && err != fuse.ErrNotCached {
			logger.Warn("Failed to tell the kernel a file's new size", logger.Fields{Operation: Open, Path: file.AbsolutePath(), FileSize: size, Error: err})
		}
	}

	resp.Handle = fuse.HandleID(handle.fhID)

	// Note: handle is already added to activeHandles inside NewFileHandle
	return handle, nil
}

// heldBeside reports whether a handle other than handle holds the file.
func (file *FileINode) heldBeside(handle *FileHandle) bool {
	file.lockFileHandles()
	defer file.unlockFileHandles()
	for _, h := range file.activeHandles {
		if h != handle {
			return true
		}
	}
	return false
}

// Unregisters an opened file handle, and reports whether it was the last one, whose close drops the staging copy
// Lock order: fileHandleMutex (1) alone
// Called from Release which holds dataMutex (3), so order is: dataMutex (3) → fileHandleMutex (1)
func (file *FileINode) RemoveHandle(handle *FileHandle) bool {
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
		return true
	}
	logger.Trace("Staging file is not closed.", file.logInfo(logger.Fields{Operation: Close}))
	return false
}

// close staging file
// Called with fileHandleMutex held by RemoveHandle()
// Note: pendingDFSWriter is not closed here: Flush closes it, or Release when
// no Flush did.
func (file *FileINode) closeStaging() {
	if file.fileProxy != nil { // if not already closed
		cached := false
		// If caching is enabled and this is a LocalRWFileProxy, add to cache, as the version that the copy
		// is of. The node may have a later one by now: a listing gives it what another client saved.
		if lrwfp, ok := file.fileProxy.(*LocalRWFileProxy); ok && StagingCache != nil && !file.unlinked.Load() && !file.isDirty && file.loadedBase != nil {
			stat, statErr := lrwfp.localFile.Stat()
			localPath := lrwfp.localFile.Name()
			if statErr == nil && localPath != "" {
				StagingCache.Put(file.AbsolutePath(), lrwfp.localFile, stat.Size(), file.loadedBase.Mtime, file.loadedBase.FileID)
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
		file.changedHere.Store(false)
		file.letGo()
		// Note: Don't reset isDirty here - it's protected by dataMutex, not fileHandleMutex
		// a successful flush clears it, and Release after the last handle, which both hold dataMutex
		logger.Info("Staging file is closed", file.logInfo(logger.Fields{Operation: Close}))
	}
}

// unlinkWait bounds how long a delete of a file, or a rename of it or over it, waits for a close of it
// that is uploading: the folder's lookups wait too. Past it the change goes on, and HopsFS refuses the
// end of an upload to a file that is gone. That close waits for the change before its next attempt.
const unlinkWait = 5 * time.Second

// lockForUnlink takes dataMutex for a delete of the file, or a rename of it or over it: held until the
// file is marked or has its new name, no write or close of it runs in between. The caller unlocks when it returns true.
func (file *FileINode) lockForUnlink() bool {
	for deadline := time.Now().Add(unlinkWait); !file.dataMutex.TryLock(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// unlink records that the file's path is no longer its name. locked: the caller holds dataMutex.
func (file *FileINode) unlink(locked bool) {
	if locked {
		file.closePendingWriter()
	}
	file.unlinked.Store(true)
}

// closePendingWriter ends the writer a new file keeps from its create, once HopsFS deleted or
// replaced the file: a refused change must leave it to the file's close. Caller holds dataMutex.
func (file *FileINode) closePendingWriter() {
	if w := file.pendingDFSWriter; w != nil {
		file.pendingDFSWriter = nil
		if err := w.Close(); err != nil {
			logger.Warn("Closed the DFS writer of a deleted file", file.logInfo(logger.Fields{Operation: Close, Error: err}))
		}
	}
}

// unlinkedByNow reports whether the file has lost its name, once a delete or a rename that is on its
// way to HopsFS has ended: HopsFS makes the change before this mount can mark the file.
func (file *FileINode) unlinkedByNow() bool {
	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	return file.unlinked.Load()
}

// Marks file as dirty (has unflushed writes)
// Must be called with dataMutex held
func (file *FileINode) markDirty() {
	file.isDirty = true
	file.changedHere.Store(true)
	file.setMtime = nil
	now := file.FileSystem.Clock.Now()
	file.updateAttrs(func(attrs *Attrs) { attrs.Mtime = now })
}

// Flushes file to DFS if dirty
// Lock order: dataMutex (3) held by caller → fileHandleMutex (1) via flushAttempt
func (file *FileINode) flushToDFS(operation string) error {
	file.flushes++
	if file.unlinked.Load() {
		file.isDirty = false
		return nil
	}
	// Check dirty flag (already protected by dataMutex held by caller)
	if !file.isDirty {
		// If there's a pending writer from file creation (e.g. touch or empty file),
		// close it synchronously here in Flush (not in async Release) to ensure the
		// file is complete in HDFS before any subsequent rename/read operations.
		if w := file.pendingDFSWriter; w != nil {
			err := w.Close()
			file.pendingDFSWriter = nil
			if err != nil {
				logger.Error("Failed to close pending DFS writer during flush", file.logInfo(logger.Fields{Operation: operation, Error: err}))
				return err
			}
			if file.setMtime != nil {
				file.statusAfterUpload(operation, w)
			}
		}
		logger.Info("Upload to DFS. Ignoring request as no data has changed", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}

	logger.Debug("Uploading to DFS", file.logInfo(logger.Fields{Operation: operation}))
	defer file.InvalidateMetadataCache()

	op := file.FileSystem.RetryPolicy.StartOperation()
	for {
		if file.unlinked.Load() { // since the attempt before
			file.isDirty = false
			return nil
		}
		logger.Debug("Flush Attempt", file.logInfo(logger.Fields{Operation: operation}))
		err := file.flushAttempt(operation)
		logger.Debug("Flush Attempt completed", file.logInfo(logger.Fields{Operation: operation}))
		if err != nil && file.unlinkedByNow() {
			continue // refused as the file is gone: a reconnect would only cut the writers of other files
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

// statusAfterUpload asks HopsFS for the status of the file that w has ended, and gives the file the
// time that a program set while its writes were still local. Both calls go by name. When another client
// has given the name to another file meanwhile, there is no status, and that file keeps its time.
// Must be called with dataMutex held
func (file *FileINode) statusAfterUpload(operation string, w HdfsWriter) *Attrs {
	mtime := file.setMtime
	file.setMtime = nil
	if StagingCache == nil && mtime == nil {
		return nil
	}
	absPath := file.AbsolutePath()
	landed, err := file.FileSystem.getDFSConnector().Stat(absPath)
	if err != nil {
		logger.Warn("Failed to stat file after upload, mtime may be stale", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil
	}
	if id := w.FileID(); id != 0 && id != landed.FileID {
		logger.Warn("Another client gave the file's name to another file during the upload", file.logInfo(logger.Fields{Operation: operation}))
		return nil
	}
	if mtime != nil {
		if err := file.FileSystem.getDFSConnector().Chtimes(absPath, *mtime); err != nil {
			logger.Warn("Failed to set the file's time after upload", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		} else {
			landed.Mtime = mtime.Truncate(time.Millisecond) // as HopsFS keeps it
		}
	}
	return &landed
}

// holdPath keeps the directories above the file where they are until release is called: a rename of one
// here waits. HopsFS can hold a call back while a directory in its path is renamed, and then that path is
// gone or another file's. It goes up from the file, as a directory that is held keeps its parent.
// Caller holds nameMutex.
func (file *FileINode) holdPath() (release func()) {
	var held []*baseDirNode
	_, parent := file.nameAndParent()
	for dir := baseOf(parent); dir != nil; dir = baseOf(parent) {
		dir.moveMutex.RLock()
		held = append(held, dir)
		_, parent = dir.nameAndParent()
	}
	return func() {
		for _, dir := range held {
			dir.moveMutex.RUnlock()
		}
	}
}

// createForUpload makes the file over the old one, in one call, so that no other client finds the name
// missing. No delete or rename here runs in between, of the file or of a directory above it: the name
// would be another file's.
func (file *FileINode) createForUpload(operation string) (HdfsWriter, error) {
	file.nameMutex.Lock()
	defer file.nameMutex.Unlock()
	if file.unlinked.Load() {
		return nil, syscall.ENOENT
	}
	defer file.holdPath()()
	absPath, cached := file.AbsolutePath(), file.attrs()
	w, err := file.FileSystem.getDFSConnector().CreateFileWithGroup(absPath, cached.Mode, true, cached.DFSGroupName)
	if err != syscall.EPERM {
		return w, err
	}
	// HopsFS asks for write access to a file that it overwrites, which mode 444 does not give, and for
	// a delete only to the folder.
	if err := file.FileSystem.getDFSConnector().Remove(absPath); err != nil {
		logger.Warn("Unable to delete the file during flush.", file.logInfo(logger.Fields{Operation: operation, Error: err}))
	}
	return file.FileSystem.getDFSConnector().CreateFileWithGroup(absPath, cached.Mode, true, cached.DFSGroupName)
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
		var createErr error
		if w, createErr = file.createForUpload(operation); createErr != nil {
			logger.Error("Error creating file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: createErr}))
			return createErr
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
		return err
	}

	uploadDuration := time.Since(uploadStartTime)
	throughputMBps := float64(written) / 1024 / 1024 / uploadDuration.Seconds()
	logger.Info(fmt.Sprintf("Uploaded to DFS in %v (%.2f MB/s)", uploadDuration, throughputMBps),
		file.logInfo(logger.Fields{Operation: operation, Bytes: written}))

	file.updateAttrs(func(attrs *Attrs) { attrs.Size = written })

	// The server-assigned mtime is needed for cache validation on subsequent reads. Without a status
	// the local copy is not kept.
	landed := file.statusAfterUpload(operation, w)
	file.lockFileHandles()
	file.loadedBase = landed
	if landed != nil {
		file.changedHere.Store(false) // an open beside a reader can compare the copy with HopsFS again
	}
	file.unlockFileHandles()
	if landed != nil {
		file.updateAttrs(func(attrs *Attrs) {
			attrs.Mtime = landed.Mtime
			attrs.Size = landed.Size
			attrs.FileID = landed.FileID
		})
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

	if file.unlinked.Load() && !req.Valid.Size() {
		// Of a deleted file that a handle still holds: here only.
		file.updateAttrs(func(attrs *Attrs) {
			if req.Valid.Mode() {
				attrs.Mode = req.Mode
			}
			if req.Valid.Uid() {
				attrs.Uid = req.Uid
			}
			if req.Valid.Gid() {
				attrs.Gid = req.Gid
			}
			if req.Valid.Mtime() {
				attrs.Mtime = req.Mtime
			}
		})
		return nil
	}

	if req.Valid.Size() {
		if !req.Valid.Handle() { // truncate(2): no open has asked
			file.lockFile()
			err := file.checkWriteAccess()
			file.unlockFile()
			if err != nil {
				return err
			}
		}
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

	if err := file.setModeAndOwner(req, resp); err != nil {
		return err
	}
	return file.setTimes(req, resp)
}

// Lock order: fileMutex (2) alone
func (file *FileINode) setModeAndOwner(req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	file.lockFile()
	defer file.unlockFile()

	path := file.AbsolutePath()

	if req.Valid.Mode() || req.Valid.Uid() || req.Valid.Gid() {
		file.readAccessCheckedPath = ""
		defer file.writeAccess.forget()
	}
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

	return nil
}

// Lock order: dataMutex (3) alone
func (file *FileINode) setTimes(req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	file.lockData()
	defer file.unlockData()

	if req.Valid.Mtime() && (file.isDirty || file.pendingDFSWriter != nil) {
		// The close writes the file to HopsFS again: the time is set after that.
		mtime := req.Mtime.Truncate(time.Second)
		file.setMtime = &mtime
		file.updateAttrs(func(attrs *Attrs) { attrs.Mtime = mtime })
		return nil
	}
	return UpdateTS(&file.attrCache, file.FileSystem, file.AbsolutePath(), req, resp)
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

// id is the file that an existing one has to be, 0 for any: see sameFile.
func (file *FileINode) createStagingFile(operation string, existsInDFS bool, id uint64) (*os.File, error) {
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
		if err := sameFile(id, upstreamInfo.FileID); err != nil {
			return nil, err
		}

		// Check if we have a valid cached staging file for this path
		if StagingCache != nil {
			if localFile, ok := StagingCache.Get(absPath, int64(upstreamInfo.Size), upstreamInfo.Mtime, upstreamInfo.FileID); ok {
				logger.Debug("Using cached staging file", file.logInfo(logger.Fields{Operation: operation}))
				file.loadedBase = &upstreamInfo
				return localFile, nil
			}
		}
	}

	return file.newStagingFile(operation, existsInDFS, id)
}

// newStagingFile creates an unlinked staging file and optionally downloads content from DFS.
func (file *FileINode) newStagingFile(operation string, download bool, id uint64) (*os.File, error) {
	stagingFile, err := os.CreateTemp(StagingDir, "stage")
	if err != nil {
		logger.Error("Failed to create staging file", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	// Unlink the file immediately - the handle remains valid but the file is not visible on disk.
	os.Remove(stagingFile.Name())
	file.loadedBase = nil

	if download {
		if err := file.downloadToStaging(stagingFile, operation, id); err != nil {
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

// sameFile is ESTALE when the file found under a name is not the one with this id: the name went
// to another file, and nothing of that one may be taken for this one's. An id of 0 is not known.
func sameFile(id, found uint64) error {
	if id != 0 && found != 0 && id != found {
		return syscall.ESTALE
	}
	return nil
}

// statusOf is what HopsFS said of the file that reader reads, with no id when the reader does not tell.
func statusOf(reader ReadSeekCloser) Attrs {
	if r, ok := reader.(*HdfsReader); ok {
		return r.Status()
	}
	return Attrs{}
}

func (file *FileINode) downloadToStaging(stagingFile *os.File, operation string, id uint64) error {
	absPath := file.AbsolutePath()

	reader, err := file.FileSystem.getDFSConnector().OpenRead(absPath)
	if err != nil {
		logger.Error("Failed to open file in DFS", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return err
	}
	defer reader.Close()
	if err := sameFile(id, statusOf(reader).FileID); err != nil {
		return err
	}

	// The bytes are of this version: the reader keeps the file that it opened.
	if r, ok := reader.(interface{ Status() Attrs }); ok {
		status := r.Status()
		file.loadedBase = &status
	}

	nc, err := copyWhole(stagingFile, reader)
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

// stagingForWrite makes the staging copy for the first write to the file that reader has open.
// When this mount renamed or deleted the file during the copy, it starts again: under the file's
// new name, or from the reader. When another client gave the name to another file, it is ESTALE:
// the change has no file on HopsFS that it could go to.
//
// A file that left its folder is back in it before HopsFS is asked for the name, and through the copy:
// a delete or a rename here in that time finds the file and marks it. Without a copy it leaves again.
// No stat takes it out meanwhile, as that needs fileHandleMutex, which the caller holds.
func (file *FileINode) stagingForWrite(reader ReadSeekCloser) (*os.File, error) {
	left := file.hasLeft()
	for {
		if file.unlinked.Load() {
			return file.stagingFromReader(reader, Open)
		}
		absPath := file.AbsolutePath()
		if !file.keepName() {
			if file.unlinked.Load() {
				continue
			}
			return nil, syscall.ESTALE
		}
		stagingFile, err := file.createStagingFile(Open, true, statusOf(reader).FileID)
		if err == nil {
			return stagingFile, nil
		}
		if !file.unlinked.Load() && file.AbsolutePath() == absPath {
			if left {
				name, parent := file.nameAndParent()
				if dir := baseOf(parent); dir != nil && dir.removeAndRetire(name, file) {
					dir.lookUpAgain(parent, name)
				}
			}
			return nil, err
		}
	}
}

// boundedReader bounds each read of a deleted file's copy, and not the copy: a large file takes
// longer than one read.
type boundedReader struct{ *HdfsReader }

func (r boundedReader) Read(b []byte) (int, error) {
	r.SetDeadline(time.Now().Add(deletedReadWait))
	return r.HdfsReader.Read(b)
}

// stagingFromReader makes the staging copy of a deleted file from the reader its handles still
// hold: the path may be another file's.
func (file *FileINode) stagingFromReader(reader ReadSeekCloser, operation string) (*os.File, error) {
	stagingFile, err := file.newStagingFile(operation, false, 0)
	if err != nil {
		return nil, err
	}
	if r, ok := reader.(*HdfsReader); ok {
		reader = boundedReader{r}
	}
	if err = reader.Seek(0); err == nil {
		_, err = copyWhole(stagingFile, reader)
	}
	if err != nil {
		stagingFile.Close()
		logger.Error("Failed to copy a deleted file to staging", file.logInfo(logger.Fields{Operation: operation, Error: err}))
		return nil, err
	}
	return stagingFile, nil
}

// copyWhole copies the file. A connection that ends can look like the end of the file: a copy
// shorter than the file is EIO, since the close would upload it over the file.
func copyWhole(to io.Writer, reader ReadSeekCloser) (int64, error) {
	n, err := io.Copy(to, reader)
	if r, ok := reader.(interface{ Size() int64 }); ok && err == nil && n < r.Size() {
		err = syscall.EIO
	}
	return n, err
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

	if operation == Create {
		// there must be no existing file handles for create operation, see Create
		if file.fileProxy != nil {
			return nil, syscall.ESTALE
		}
		if err := file.checkDiskSpace(); err != nil {
			return nil, err
		}
		stagingFile, err := file.createStagingFile(operation, existsInDFS, 0)
		if err != nil {
			return nil, err
		}
		fh.File.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
		logger.Info("Opened file, RW handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
	} else {
		readable := !flags.IsWriteOnly()
		if !flags.IsReadOnly() && (file.newToKernel.Load() || file.hasLeft() && !file.unlinked.Load()) {
			file.leaveFolder()
			return nil, syscall.ESTALE // see takeOpened and keepName
		}
		if file.fileProxy != nil && file.savedByAnother() {
			file.leaveFolder()
			return nil, syscall.ESTALE // the kernel looks the name up again and gets a new node
		}
		if file.fileProxy != nil {
			if readable {
				if err := file.checkReadAccess(file.AbsolutePath()); err != nil {
					return nil, err
				}
			}
			logger.Info("Opened file, Returning existing handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
		} else {
			absPath, known := file.AbsolutePath(), file.attrs().FileID

			// Try to get from cache or download to cache
			if StagingCache != nil {
				localFile, err := StagingCache.GetOrLoad(file, operation, readable)
				if err != nil {
					return nil, err
				}
				if localFile != nil {
					if err := file.takeOpened(flags, known, file.loadedBase, false); err != nil {
						localFile.Close()
						return nil, err
					}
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
				opened := statusOf(reader)
				if err := file.takeOpened(flags, known, &opened, true); err != nil {
					reader.Close()
					return nil, err
				}
				fh.File.fileProxy = &RemoteROFileProxy{hdfsReader: reader, file: file}
				logger.Info("Opened file, RO handle", fh.logInfo(logger.Fields{Operation: operation, Flags: fh.fileFlags}))
			}
			file.sharedUntil = file.FileSystem.Clock.Now().Add(CacheAttrsTimeDuration)
		}
	}

	// Add handle to activeHandles while still holding fileHandleMutex to prevent race condition.
	// Without this, there's a window between NewFileHandle returning and AddHandle being called
	// where another handle's Release could call closeStaging() (setting fileProxy=nil) because
	// activeHandles appears empty.
	file.activeHandles = append(file.activeHandles, fh)

	return fh, nil
}

// takeOpened decides on what an open found under the name. known is the id of the file that the
// kernel looked up, opened what HopsFS said of the one that was opened: another client may have saved
// over it in between. A handle that only reads takes the file that is there now, and Open tells the
// kernel its size. One that writes would append at the old end before the kernel asks for that size,
// so ESTALE has the kernel look the name up again, and that needs a new node. held: a reader keeps the
// file, since there is no local copy. Caller holds fileHandleMutex.
func (file *FileINode) takeOpened(flags fuse.OpenFlags, known uint64, opened *Attrs, held bool) error {
	if opened == nil || opened.FileID == 0 {
		return nil
	}
	err := sameFile(known, opened.FileID)
	if err != nil && !flags.IsReadOnly() {
		file.leaveFolder()
		return err
	}
	file.opened(opened, err != nil, held)
	if err != nil {
		file.newToKernel.Store(true)
	}
	return nil
}

// savedByAnother reports whether another client has saved or deleted the file whose copy its open
// handles share, so that an open has to get a node of its own. It asks HopsFS once in the time that
// attributes live. A handle that may write keeps every open on its copy, also before its first write:
// a delete or a rename here finds the file by its node in the folder, and with two nodes its close
// would write over what the others see. Caller holds fileHandleMutex.
func (file *FileINode) savedByAnother() bool {
	now := file.FileSystem.Clock.Now()
	if file.unlinked.Load() || file.changedHere.Load() || !now.After(file.sharedUntil) {
		return false
	}
	for _, h := range file.activeHandles {
		if !h.fileFlags.IsReadOnly() {
			return false
		}
	}
	var held Attrs
	switch p := file.fileProxy.(type) {
	case *RemoteROFileProxy:
		held = statusOf(p.hdfsReader)
	case *LocalRWFileProxy:
		if file.loadedBase != nil {
			held = *file.loadedBase
		}
	}
	if held.FileID == 0 {
		return false
	}
	found, err := file.FileSystem.getDFSConnector().Stat(file.AbsolutePath())
	if err != nil {
		return err == syscall.ENOENT
	}
	if found.FileID != held.FileID || found.Size != held.Size || !found.Mtime.Equal(held.Mtime) {
		return true
	}
	file.sharedUntil = now.Add(CacheAttrsTimeDuration)
	return false
}

// keepName reports whether the file has its name in its folder. A delete or a rename here finds the
// file by that name, to keep its close from writing there. So a file that left its folder gets its
// name back for a write, which then asks HopsFS for it. It takes no write when another node has the
// name, or while a delete or a rename of the name is on its way.
func (file *FileINode) keepName() bool {
	if !file.hasLeft() {
		return true
	}
	name, parent := file.nameAndParent()
	dir := baseOf(parent)
	return dir != nil && dir.putBack(name, file)
}

// leaveFolder takes the node out of its folder, as its name is another file's now.
func (file *FileINode) leaveFolder() {
	name, parent := file.nameAndParent()
	if dir := baseOf(parent); dir != nil {
		dir.removeAndRetire(name, file)
	}
}

// checkReadAccess asks the namenode whether the connection user may read absPath, unless
// that already passed for the same path within the attr TTL. Read opens that may be served
// without a namenode read call it: NewFileHandle before sharing an open proxy, and
// StagingFileCache.GetOrLoad when the cache holds the file (HOPSFS-432). A denial is EPERM.
// Caller holds fileMutex.
func (file *FileINode) checkReadAccess(absPath string) error {
	if file.unlinked.Load() {
		return nil // a handle that passed the check holds the file
	}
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
	} else if file.fileProxy == nil {
		// A truncate by path waited for the release of the last handle. Not ESTALE: the kernel would
		// try again, find no handle, and tell the program that the file is truncated.
		return syscall.EIO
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
		stagingFile, err := file.stagingForWrite(remoteROFileProxy.hdfsReader)
		if err != nil {
			file.fileProxy = remoteROFileProxy
			return err
		}

		remoteROFileProxy.hdfsReader.Close() // close this read only handle
		file.fileProxy = &LocalRWFileProxy{localFile: stagingFile, file: file}
		file.letGo()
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
