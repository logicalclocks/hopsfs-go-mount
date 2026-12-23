// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"errors"
	"io"
	"os"
	"syscall"
	"time"

	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

type RemoteROFileProxy struct {
	hdfsReader ReadSeekCloser
	file       *FileINode
}

var _ FileProxy = (*RemoteROFileProxy)(nil)

func (p *RemoteROFileProxy) Truncate(size int64) (int64, error) {
	// No locking needed - caller holds dataMutex which serializes all I/O
	logger.Fatal("Truncate API is not supported. Read only mode", nil)
	return 0, nil
}

func (p *RemoteROFileProxy) WriteAt(b []byte, off int64) (n int, err error) {
	// No locking needed - caller holds dataMutex which serializes all I/O
	logger.Fatal("WriteAt API is not supported. Read only mode", nil)
	return 0, nil
}

func (p *RemoteROFileProxy) ReadAt(b []byte, off int64) (int, error) {
	// No locking needed - caller holds dataMutex which serializes all I/O
	logger.Trace("RemoteFileProxy ReadAt", p.file.logInfo(logger.Fields{Operation: Read, Offset: off}))

	if off < 0 {
		logger.Error("WriteAt. Negative offset", logger.Fields{Path: p.file.AbsolutePath()})
		return 0, syscall.EINVAL
	}
	maxBytesToRead := len(b)

	// The datanodes drop a deleted file's blocks after a while. The client would then wait a minute
	// for the object store to get them.
	if r, ok := p.hdfsReader.(*HdfsReader); ok && p.file.unlinked.Load() {
		r.SetDeadline(time.Now().Add(deletedReadWait))
	}

	if err := p.hdfsReader.Seek(off); err != nil {
		return 0, err
	}

	var err error = nil
	var n int = 0
	for start, relocated := time.Now(), false; len(b) > 0; {
		m, e := p.hdfsReader.Read(b)

		if m > 0 {
			n += m
			b = b[m:]
		}

		if r, ok := p.hdfsReader.(*HdfsReader); ok && e == io.EOF && off+int64(n) < r.Size() {
			e = syscall.EIO // a connection that ended, not the file
		}
		if e != nil {
			if !relocated && time.Since(start) < relocateWithin && p.relocate(e) {
				relocated = true
				continue
			}
			err = e
			break
		}
	}

	if err != nil && err == io.EOF && n > 0 {
		// no need to throw io.EOF
		logger.Trace("RemoteFileProxy Finished reading", nil)
		err = nil
	}

	logger.Trace("RemoteFileProxy ReadAt", p.file.logInfo(logger.Fields{Operation: Read, MaxBytesToRead: maxBytesToRead,
		BytesRead: n, Error: err, Offset: off}))
	return n, err
}

// deletedReadWait bounds a read of a deleted file.
const deletedReadWait = 10 * time.Second

// relocateWithin bounds the first try of a read that is tried again: one that already spent the
// client's wait for the object store, a minute, is not.
const relocateWithin = 10 * time.Second

// relocate prepares a second try of a read that failed: the blocks may have moved since the open.
// The file is asked for by the name it has now. A deleted one has none.
func (p *RemoteROFileProxy) relocate(failure error) bool {
	r, ok := p.hdfsReader.(*HdfsReader)
	if !ok || failure == io.EOF || errors.Is(failure, os.ErrPermission) || p.file.unlinked.Load() {
		return false
	}
	err := r.Relocate(p.file.AbsolutePath())
	logger.Warn("A read failed, so the file's blocks were located again", p.file.logInfo(logger.Fields{Operation: Read, Error: failure, "relocate": err}))
	return err == nil
}

func (p *RemoteROFileProxy) SeekToStart() (err error) {
	// No locking needed - caller holds dataMutex which serializes all I/O
	err = p.hdfsReader.Seek(0)
	if err != nil {
		logger.Debug("RemoteFileProxy SeekToStart failed", p.file.logInfo(logger.Fields{Operation: SeekToStart, Offset: 0, Error: err}))
		return err
	} else {
		logger.Debug("RemoteFileProxy SeekToStart", p.file.logInfo(logger.Fields{Operation: SeekToStart, Offset: 0}))
		return nil
	}

}

func (p *RemoteROFileProxy) Read(b []byte) (n int, err error) {
	// No locking needed - caller holds dataMutex which serializes all I/O
	n, err = p.hdfsReader.Read(b)

	if err != nil {
		logger.Trace("RemoteFileProxy Read", p.file.logInfo(logger.Fields{Operation: Read, MaxBytesToRead: len(b), Error: err}))
		return n, err
	} else {
		logger.Trace("RemoteFileProxy Read", p.file.logInfo(logger.Fields{Operation: Read, MaxBytesToRead: len(b), TotalBytesRead: n}))
		return n, nil
	}
}

func (p *RemoteROFileProxy) Close() error {
	//NOTE: Locking is done in File.go (closeStaging and upgradeHandleForWriting hold fileHandleMutex)
	err := p.hdfsReader.Close()
	if err != nil {
		logger.Debug("RemoteFileProxy Close failed", p.file.logInfo(logger.Fields{Operation: Close, Error: err}))
		return err
	} else {
		logger.Debug("RemoteFileProxy Close", p.file.logInfo(logger.Fields{Operation: Close}))
		return nil
	}
}

func (p *RemoteROFileProxy) Sync() error {
	// No locking needed - caller holds dataMutex which serializes all I/O
	logger.Fatal("Sync API is not supported. Read only mode", nil)
	return nil
}
