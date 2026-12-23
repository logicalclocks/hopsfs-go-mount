// Copyright (c) Microsoft. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"syscall"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Allows to open an HDFS file as a seekable read-only stream
// Concurrency: not thread safe: at most on request at a time
type HdfsReader struct {
	BackendReader *hdfs.FileReader
	status        Attrs
}

var _ ReadSeekCloser = (*HdfsReader)(nil) // ensure HdfsReader implements ReadSeekCloser

// Creates new instance of HdfsReader. status is the file status the open of backendReader read.
func NewHdfsReader(backendReader *hdfs.FileReader, status Attrs) ReadSeekCloser {
	return &HdfsReader{BackendReader: backendReader, status: status}
}

// Status is the file status the namenode gave when the file was opened. The
// bytes are read after it, so it never postdates them.
func (hr *HdfsReader) Status() Attrs {
	return hr.status
}

// Read a chunk of data
func (hr *HdfsReader) Read(buffer []byte) (int, error) {
	return hr.BackendReader.Read(buffer)
}

// Seeks to a given position
func (hr *HdfsReader) Seek(pos int64) error {
	actualPos, err := hr.BackendReader.Seek(pos, 0)
	if err != nil {
		return unwrapAndTranslateError(err)
	}
	if pos != actualPos {
		logger.Error(fmt.Sprintf("Can't seek to requested position. Req Pos: %d", pos),
			logger.Fields{Path: hr.BackendReader.Name()})
		return syscall.EINVAL
	}
	return nil
}

// Returns current position
func (hr *HdfsReader) Position() (int64, error) {
	actualPos, err := hr.BackendReader.Seek(0, 1)
	if err != nil {
		return 0, unwrapAndTranslateError(err)
	}
	return actualPos, nil
}

// Size is the length of the file when it was opened
func (hr *HdfsReader) Size() int64 {
	return hr.BackendReader.Stat().Size()
}

// SetDeadline bounds the reads from here on. The zero time takes the bound away.
func (hr *HdfsReader) SetDeadline(t time.Time) {
	hr.BackendReader.SetDeadline(t)
}

// Relocate asks where the file's blocks are now. path is the name the file has now: another file
// there is an error, and the reader stays as it is.
func (hr *HdfsReader) Relocate(path string) error {
	return unwrapAndTranslateError(hr.BackendReader.Relocate(path))
}

// Closes the stream
func (hr *HdfsReader) Close() error {
	return unwrapAndTranslateError(hr.BackendReader.Close())
}
