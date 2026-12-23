// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"io"
	"sync"
	"syscall"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"golang.org/x/net/context"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Represents a handle to an open file
type FileHandle struct {
	File              *FileINode
	mutex             sync.Mutex     // all operations on the handle are serialized to simplify invariants
	fileFlags         fuse.OpenFlags // flags used to creat the file
	tatalBytesRead    int64
	totalBytesWritten int64
	owes              int    // File.flushes + 1 at the last write or truncate: no close or fsync has begun since then (protected by File.dataMutex)
	fhID              uint64 // file handle id. for debugging only
}

// Verify that *FileHandle implements necesary FUSE interfaces
var _ fs.Node = (*FileHandle)(nil)
var _ fs.HandleReader = (*FileHandle)(nil)
var _ fs.HandleReleaser = (*FileHandle)(nil)
var _ fs.HandleWriter = (*FileHandle)(nil)
var _ fs.NodeFsyncer = (*FileHandle)(nil)
var _ fs.HandleFlusher = (*FileHandle)(nil)
var _ fs.HandlePoller = (*FileHandle)(nil)

func (fh *FileHandle) dataChanged() bool {
	if fh.totalBytesWritten > 0 {
		return true
	} else {
		return false
	}
}

// Lock order: dataMutex (3) → fileHandleMutex (1) via upgradeHandleForWriting
func (fh *FileHandle) Truncate(size int64) error {
	fh.File.lockData()
	defer fh.File.unlockData()

	// as an optimization the file is initially opened in readonly mode
	err := fh.File.upgradeHandleForWriting(fh, Truncate)
	if err != nil {
		return err
	}

	sizeChanged, err := fh.File.fileProxy.Truncate(size)
	if err != nil {
		logger.Error("Failed to truncate file", fh.logInfo(logger.Fields{Operation: Truncate, Bytes: size, Error: err}))
		return err
	}

	fh.totalBytesWritten += sizeChanged

	// Mark file as dirty (protected by dataMutex we're holding)
	fh.File.markDirty()
	fh.owes = fh.File.flushes + 1

	logger.Info("Truncated file", fh.logInfo(logger.Fields{Operation: Truncate, Bytes: size}))
	return nil
}

// Returns attributes of the file associated with this handle
// Delegates to File.Attr which handles its own locking (fileMutex → fileHandleMutex)
// Note: No dataMutex here to avoid invalid lock order dataMutex (3) → fileMutex (2)
func (fh *FileHandle) Attr(ctx context.Context, a *fuse.Attr) error {
	return fh.File.Attr(ctx, a)
}

// Responds to FUSE Read request
// Lock order: dataMutex (3) alone
func (fh *FileHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	fh.File.lockData()
	defer fh.File.unlockData()

	buf := resp.Data[0:req.Size]
	nr, err := fh.File.fileProxy.ReadAt(buf, req.Offset)
	resp.Data = buf[0:nr]
	fh.tatalBytesRead += int64(nr)

	if err != nil {
		if err == io.EOF {
			logger.Debug("Completed reading", fh.logInfo(logger.Fields{Operation: Read, Error: err, Bytes: nr}))
			if nr >= 0 {
				return nil
			} else {
				return err
			}
		} else {
			logger.Error("Failed to read", fh.logInfo(logger.Fields{Operation: Read, Error: err, Bytes: nr}))
			return err
		}
	}
	return err
}

// Responds to FUSE Write request
// Lock order: dataMutex (3) → fileHandleMutex (1) via upgradeHandleForWriting
func (fh *FileHandle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	fh.File.lockData()
	defer fh.File.unlockData()

	// as an optimization the file is initially opened in readonly mode. A
	// failed upgrade leaves the read only proxy, whose WriteAt is fatal, so
	// its error must go back to the caller instead of into WriteAt.
	if err := fh.File.upgradeHandleForWriting(fh, Write); err != nil {
		logger.Error("Failed to upgrade file handle for writing", fh.logInfo(logger.Fields{Operation: Write, Error: err}))
		return err
	}

	offset := req.Offset
	if lrwfp, ok := fh.File.fileProxy.(*LocalRWFileProxy); ok && req.FileFlags&fuse.OpenAppend != 0 && req.Flags&fuse.WriteCache == 0 {
		// The kernel puts an append at the end it knows, which another client may have moved.
		info, err := lrwfp.localFile.Stat()
		if err != nil {
			logger.Error("Failed to find the end of the staging file", fh.logInfo(logger.Fields{Operation: Write, Error: err}))
			return err
		}
		offset = info.Size()
	}
	nw, err := fh.File.fileProxy.WriteAt(req.Data, offset)
	resp.Size = nw
	fh.totalBytesWritten += int64(nw)
	if err != nil {
		fh.File.loadedBase = nil // part of the data may be in the copy
		logger.Error("Failed to write to staging file", fh.logInfo(logger.Fields{Operation: Write, Error: err}))
		return err
	}

	if offset != req.Offset && fh.File.FileSystem.invalidateData != nil {
		// The kernel has these bytes in its page at the end it knew. It holds that page until this
		// request is answered, so the pages go after it.
		go fh.File.FileSystem.invalidateData(fh.File)
	}

	// Mark file as dirty (protected by dataMutex we're holding)
	fh.File.markDirty()
	fh.owes = fh.File.flushes + 1

	logger.Trace("Write data to staging file", fh.logInfo(logger.Fields{Operation: Write, Bytes: nw, ReqOffset: offset}))
	return nil
}

// Responds to the FUSE Flush request.
// IMPORTANT: Data must be uploaded to DFS in Flush, not in Release (close).
// The FUSE library handles each request in a separate goroutine, and the kernel
// does not wait for Release to complete before returning from the close() syscall.
// Only Flush is synchronous - the kernel waits for Flush to complete before
// returning from close(). If we defer upload to Release, subsequent file operations
// may start before the previous file's upload is complete.
// Lock order: dataMutex (3) → fileHandleMutex (1) via flushToDFS
func (fh *FileHandle) Flush(ctx context.Context, req *fuse.FlushRequest) error {
	fh.File.lockData()
	defer fh.File.unlockData()
	return fh.File.flushToDFS(Flush)
}

// Responds to the FUSE Fsync request
// Lock order: dataMutex (3) → fileHandleMutex (1) via flushToDFS
func (fh *FileHandle) Fsync(ctx context.Context, req *fuse.FsyncRequest) error {
	// If delaySyncUntilClose is enabled, skip fsync until file close
	if fh.File.FileSystem.DelaySyncUntilClose {
		logger.Debug("Fsync deferred until close", fh.logInfo(logger.Fields{Operation: Fsync}))
		return nil
	}

	fh.File.lockData()
	defer fh.File.unlockData()
	return fh.File.flushToDFS(Fsync)
}

// Closes the handle
// NOTE: Do NOT call flushToDFS here for what a Flush has seen! Data must be uploaded in Flush(), not Release().
// Release() is asynchronous - the kernel does NOT wait for it to complete before
// returning from close(). Only Flush() is synchronous and guarantees data is uploaded
// before the close() syscall returns. Calling flushToDFS here would mean retries could
// happen after close() returns, breaking application expectations.
// A new file's DFS writer that no Flush consumed is closed here once the last
// handle is gone: it holds the file's lease. That is the case for a handle the
// kernel never received (a failed CREATE, released by Dir.Create or by the
// fuse library), for which no FLUSH comes.
// Lock order: dataMutex (3) → fileHandleMutex (1) via RemoveHandle
func (fh *FileHandle) Release(_ context.Context, _ *fuse.ReleaseRequest) error {
	fh.File.lockData()
	defer fh.File.unlockData()

	if fh.owes == fh.File.flushes+1 {
		// Only a map of the file writes after the close, and its program is done with it now, whoever
		// else has the file open. The close has answered, so an error can go to the log alone.
		if err := fh.File.flushToDFS(Close); err != nil {
			logger.Error("The upload of what a map wrote after the close failed", fh.logInfo(logger.Fields{Operation: Close, FileSize: fh.File.attrs().Size, Error: err}))
		}
	}

	//close the file handle if it is the last handle
	fh.File.InvalidateMetadataCache()
	if fh.File.RemoveHandle(fh) {
		// Changes that HopsFS refused went with the copy. Left set, the mark has the close of a later reader upload its own copy.
		fh.File.isDirty = false
	}

	if w := fh.File.pendingDFSWriter; w != nil && fh.File.countActiveHandles() == 0 {
		fh.File.pendingDFSWriter = nil
		if err := w.Close(); err != nil {
			logger.Error("Failed to close the unused DFS writer of a new file", fh.logInfo(logger.Fields{Operation: Close, Error: err}))
		}
	}

	logger.Info("Closed file handle ", fh.logInfo(logger.Fields{Operation: Close, Flags: fh.fileFlags, TotalBytesRead: fh.tatalBytesRead, TotalBytesWritten: fh.totalBytesWritten}))
	return nil
}

func (fh *FileHandle) Poll(ctx context.Context, req *fuse.PollRequest, resp *fuse.PollResponse) error {
	logger.Warn("Polling is not supported ", fh.logInfo(logger.Fields{Operation: Poll}))
	return syscall.ENOSYS
}

func (fh *FileHandle) logInfo(fields logger.Fields) logger.Fields {
	f := logger.Fields{FileHandleID: fh.fhID, Path: fh.File.AbsolutePath()}
	for k, e := range fields {
		f[k] = e
	}
	return f
}
