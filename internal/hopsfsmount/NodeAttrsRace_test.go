// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"os"
	"path"
	"sync"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newMockedFileSystem gives a file system with no staging cache, whose clock
// is one second past the zero time, so a node created with Expires at the
// zero time is stat-ed on its next Attr.
func newMockedFileSystem(t *testing.T) (*gomock.Controller, *MockHdfsAccessor, *DirINode) {
	originalCache := StagingCache
	t.Cleanup(func() { StagingCache = originalCache })
	StagingCache = nil

	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	connector := NewMockHdfsAccessor(mockCtrl)
	connector.EXPECT().TryReserve().Return(true).AnyTimes()
	fs, _ := NewFileSystem([]HdfsAccessor{connector}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	mockClock.NotifyTimeElapsed(time.Second)
	root, _ := fs.Root()
	return mockCtrl, connector, root.(*DirINode)
}

// expectWriteAccess expects the questions of an open for writing: may the user change the folder, and the file.
func expectWriteAccess(connector *MockHdfsAccessor, file string) {
	connector.EXPECT().CheckAccess(path.Dir(file), os.FileMode(0o3)).Return(nil)
	connector.EXPECT().CheckAccess(file, os.FileMode(0o2)).Return(nil)
}

// openForWrite opens the file at path write-only and writes to it, so that
// the handle holds a staging copy with data a flush must upload.
func openForWrite(t *testing.T, connector *MockHdfsAccessor, file *FileINode, path string) *FileHandle {
	t.Helper()
	// The open reads the file, the first write copies it to the staging file.
	connector.EXPECT().OpenRead(path).DoAndReturn(func(string) (ReadSeekCloser, error) {
		return &MockReadSeekCloserWithPseudoRandomContent{FileSize: 5, ReaderStats: &ReaderStats{}}, nil
	}).Times(2)
	connector.EXPECT().Stat(path).Return(Attrs{Mode: 0644, Size: 5}, nil)
	expectWriteAccess(connector, path)
	h, err := file.Open(nil, &fuse.OpenRequest{Flags: fuse.OpenWriteOnly}, &fuse.OpenResponse{})
	require.NoError(t, err)
	handle := h.(*FileHandle)
	require.NoError(t, handle.Write(nil, &fuse.WriteRequest{Data: []byte("hello")}, &fuse.WriteResponse{}))
	return handle
}

// expectUpload expects a flush to upload the file at path. uploaded, if not
// nil, runs when the upload closes its writer, the last backend call of a
// flush without a staging cache. It returns the call that makes the file.
func expectUpload(mockCtrl *gomock.Controller, connector *MockHdfsAccessor, path string, uploaded func()) *gomock.Call {
	writer := NewMockHdfsWriter(mockCtrl)
	writer.EXPECT().Write(gomock.Any()).DoAndReturn(func(p []byte) (int, error) { return len(p), nil }).AnyTimes()
	writer.EXPECT().Close().DoAndReturn(func() error {
		if uploaded != nil {
			uploaded()
		}
		return nil
	})
	return connector.EXPECT().CreateFileWithGroup(path, gomock.Any(), true, gomock.Any()).Return(writer, nil)
}

// newMeeting returns a function that each of two goroutines calls once, and
// that returns in both once both have called it. A goroutine of a pair calls
// it after its last mock call before the access the pair is about: gomock's
// controller takes one mutex for every call, which orders accesses that come
// after mock calls made in turn, and so hides their race from -race.
func newMeeting(t *testing.T) func() {
	var arrived sync.WaitGroup
	arrived.Add(2)
	both := make(chan struct{})
	go func() {
		arrived.Wait()
		close(both)
	}()
	return func() {
		arrived.Done()
		select {
		case <-both:
		case <-time.After(10 * time.Second):
			t.Error("the other operation of the pair never reached the meeting")
		}
	}
}

func runConcurrently(a, b func()) {
	var done sync.WaitGroup
	done.Add(2)
	go func() {
		defer done.Done()
		a()
	}()
	go func() {
		defer done.Done()
		b()
	}()
	done.Wait()
}

// Each test runs two operations that access one node's cached attributes or
// parent, and took no lock in common before HOPSFS-463, at the same time.
// They find that only under go test -race, which then fails the test.

func TestListingAndFlushOfAFileShareItsAttributes(t *testing.T) {
	mockCtrl, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)
	handle := openForWrite(t, connector, file, "/f")

	meet := newMeeting(t)
	connector.EXPECT().ReadDir("/").DoAndReturn(func(string) ([]Attrs, error) {
		meet()
		return []Attrs{{Name: "f", Mode: 0644, Size: 9}}, nil
	})
	expectUpload(mockCtrl, connector, "/f", meet)
	runConcurrently(
		func() {
			_, err := root.ReadDirAll(nil)
			assert.Nil(t, err)
		},
		func() { assert.Nil(t, handle.Flush(nil, nil)) },
	)
	assert.Nil(t, handle.Release(nil, nil))
}

func TestListingAndTruncateOfAFileShareItsAttributes(t *testing.T) {
	mockCtrl, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)
	handle := openForWrite(t, connector, file, "/f")

	meet := newMeeting(t)
	connector.EXPECT().ReadDir("/").DoAndReturn(func(string) ([]Attrs, error) {
		meet()
		return []Attrs{{Name: "f", Mode: 0644, Size: 9}}, nil
	})
	runConcurrently(
		func() {
			_, err := root.ReadDirAll(nil)
			assert.Nil(t, err)
		},
		// A truncate of a staged file makes no backend call.
		func() {
			meet()
			assert.Nil(t, file.Setattr(nil, &fuse.SetattrRequest{Valid: fuse.SetattrSize, Size: 2}, &fuse.SetattrResponse{}))
		},
	)
	expectUpload(mockCtrl, connector, "/f", nil) // by the release, as no flush came before it
	assert.Nil(t, handle.Release(nil, nil))
}

func TestListingAndChmodOfAFileShareItsAttributes(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	meet := newMeeting(t)
	connector.EXPECT().ReadDir("/").DoAndReturn(func(string) ([]Attrs, error) {
		meet()
		return []Attrs{{Name: "f", Mode: 0644, Size: 9}}, nil
	})
	connector.EXPECT().Chmod("/f", os.FileMode(0600)).DoAndReturn(func(string, os.FileMode) error {
		meet()
		return nil
	})
	runConcurrently(
		func() {
			_, err := root.ReadDirAll(nil)
			assert.Nil(t, err)
		},
		func() {
			assert.Nil(t, file.Setattr(nil, &fuse.SetattrRequest{Valid: fuse.SetattrMode, Mode: 0600}, &fuse.SetattrResponse{}))
		},
	)
}

// A file's path is built from the name and parent of every directory above it.
func TestRenameOfADirectoryAndFlushOfAFileInItShareTheDirectorysName(t *testing.T) {
	mockCtrl, connector, root := newMockedFileSystem(t)
	dir := root.addOrUpdateChildInodeAttrs("test", "s", Attrs{Name: "s", Mode: os.ModeDir | 0755}).(*DirINode)
	file := dir.addOrUpdateChildInodeAttrs("test", "x", Attrs{Name: "x", Mode: 0644, Size: 5}).(*FileINode)
	handle := openForWrite(t, connector, file, "/s/x")

	meet := newMeeting(t)
	connector.EXPECT().Rename2("/s", "/s2", gomock.Any()).DoAndReturn(func(string, string, hdfs.RenameOptions) error {
		meet()
		return nil
	})
	// A rename holds the folder's path from its start, and an upload would wait for its end to make the file.
	made := make(chan struct{})
	expectUpload(mockCtrl, connector, "/s/x", meet).Do(func(string, os.FileMode, bool, string) { close(made) })
	runConcurrently(
		func() {
			<-made
			assert.Nil(t, root.Rename(nil, &fuse.RenameRequest{OldName: "s", NewName: "s2"}, root))
		},
		func() { assert.Nil(t, handle.Flush(nil, nil)) },
	)
	assert.Nil(t, handle.Release(nil, nil))
}

func TestListingAboveADirectoryAndFlushOfAFileInItShareTheDirectorysName(t *testing.T) {
	mockCtrl, connector, root := newMockedFileSystem(t)
	dir := root.addOrUpdateChildInodeAttrs("test", "s", Attrs{Name: "s", Mode: os.ModeDir | 0755}).(*DirINode)
	file := dir.addOrUpdateChildInodeAttrs("test", "x", Attrs{Name: "x", Mode: 0644, Size: 5}).(*FileINode)
	handle := openForWrite(t, connector, file, "/s/x")

	meet := newMeeting(t)
	connector.EXPECT().ReadDir("/").DoAndReturn(func(string) ([]Attrs, error) {
		meet()
		return []Attrs{{Name: "s", Mode: os.ModeDir | 0700}}, nil
	})
	expectUpload(mockCtrl, connector, "/s/x", meet)
	runConcurrently(
		func() {
			_, err := root.ReadDirAll(nil)
			assert.Nil(t, err)
		},
		func() { assert.Nil(t, handle.Flush(nil, nil)) },
	)
	assert.Nil(t, handle.Release(nil, nil))
}
