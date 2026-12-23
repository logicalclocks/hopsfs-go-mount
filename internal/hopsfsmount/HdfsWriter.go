// Copyright (c) Microsoft. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"errors"
	"os"
	"syscall"

	"github.com/colinmarc/hdfs/v2"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

// Allows to open HDFS file as a seekable/flushable/truncatable write-only stream
// Concurrency: not thread safe: at most on request at a time
type HdfsWriter interface {
	Seek(pos int64) error             // Seeks to a given position
	Write(buffer []byte) (int, error) // Writes chunk of data
	Flush() error                     // Flushes all the data
	Close() error                     // Closes the stream
	Truncate() error                  // Truncate the HDFS file at a given position
	FileID() uint64                   // The id of the file, which stays when its name goes to another file. 0: unknown
}

type hdfsWriterImpl struct {
	BackendWriter *hdfs.FileWriter
}

var _ HdfsWriter = (*hdfsWriterImpl)(nil) // ensure hdfsWriterImpl implements HdfsWriter

// Creates new instance of HdfsWriter
func NewHdfsWriter(backendWriter *hdfs.FileWriter) HdfsWriter {
	return &hdfsWriterImpl{BackendWriter: backendWriter}
}

func (w *hdfsWriterImpl) FileID() uint64 { return w.BackendWriter.FileId() }

// Seeks to a given position
func (w *hdfsWriterImpl) Seek(pos int64) error {
	logger.Error("Seek is not implemented", nil)
	return syscall.ENOSYS
}

// Writes chunk of data
func (w *hdfsWriterImpl) Write(buffer []byte) (int, error) {
	written, err := w.BackendWriter.Write(buffer)
	return written, uploadError(err)
}

// Flushes all the data
func (w *hdfsWriterImpl) Flush() error {
	logger.Error("Flush is not implemented", nil)
	return syscall.ENOSYS
}

// Closes the stream
func (w *hdfsWriterImpl) Truncate() error {
	logger.Error("Truncate is not implemented", nil)
	return syscall.ENOSYS
}

// Truncate the HDFS file at a given position
func (w *hdfsWriterImpl) Close() error {
	return uploadError(w.BackendWriter.Close())
}

// refusedError is the EIO of an upload that the namenode refused: the connection to it works.
type refusedError struct{ syscall.Errno }

// uploadError translates an error of an upload. The client gives an error that the namenode answered as
// a bare EIO or as an hdfs.Error, and that of a connection as it came.
func uploadError(err error) error {
	translated := unwrapAndTranslateError(err)
	if translated != syscall.EIO {
		return translated
	}
	if p, ok := err.(*os.PathError); ok {
		err = p.Err
	}
	var answer hdfs.Error
	if err == syscall.EIO || errors.As(err, &answer) {
		return refusedError{syscall.EIO}
	}
	return translated
}
