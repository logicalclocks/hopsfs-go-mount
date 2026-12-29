// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"io"
	"os"
	"syscall"
	"testing"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeHopsFS answers a mock accessor from a map of paths, giving every created file a new file
// id as the namenode does, and records the calls that change it.
type fakeHopsFS struct {
	t          *testing.T
	root       *DirINode
	nextID     uint64
	ids        map[string]uint64 // path -> file id
	content    map[uint64]string // file id -> bytes of a live file
	calls      []string
	failCreate int // creates still to fail with EIO
}

type fakeWriter struct {
	fs   *fakeHopsFS
	id   uint64
	path string
}

func (w *fakeWriter) FileId() uint64   { return w.id }
func (w *fakeWriter) Seek(int64) error { return syscall.ENOSYS }
func (w *fakeWriter) Flush() error     { return syscall.ENOSYS }
func (w *fakeWriter) Truncate() error  { return syscall.ENOSYS }

// The namenode finds the file by its id, so a writer of a deleted or replaced file fails.
func (w *fakeWriter) Write(b []byte) (int, error) {
	if _, live := w.fs.content[w.id]; !live {
		return 0, syscall.EIO
	}
	w.fs.content[w.id] += string(b)
	return len(b), nil
}

func (w *fakeWriter) Close() error {
	if _, live := w.fs.content[w.id]; !live {
		return syscall.EIO
	}
	w.fs.calls = append(w.fs.calls, fmt.Sprintf("UPLOADED %s %q", w.path, w.fs.content[w.id]))
	return nil
}

type fakeReader struct {
	id      uint64
	content string
	pos     int
}

func (r *fakeReader) FileId() uint64           { return r.id }
func (r *fakeReader) Seek(pos int64) error     { r.pos = int(pos); return nil }
func (r *fakeReader) Position() (int64, error) { return int64(r.pos), nil }
func (r *fakeReader) Close() error             { return nil }
func (r *fakeReader) Read(b []byte) (int, error) {
	if r.pos >= len(r.content) {
		return 0, io.EOF
	}
	n := copy(b, r.content[r.pos:])
	r.pos += n
	return n, nil
}

func newFakeHopsFS(t *testing.T) *fakeHopsFS {
	originalCache := StagingCache
	t.Cleanup(func() { StagingCache = originalCache })
	StagingCache = nil

	f := &fakeHopsFS{t: t, nextID: 100, ids: map[string]uint64{}, content: map[uint64]string{}}
	ctrl := gomock.NewController(t)
	clock := &MockClock{}
	acc := NewMockHdfsAccessor(ctrl)
	acc.EXPECT().TryReserve().Return(true).AnyTimes()
	acc.EXPECT().Close().Return(nil).AnyTimes()
	acc.EXPECT().Stat(gomock.Any()).DoAndReturn(func(path string) (Attrs, error) {
		id, ok := f.ids[path]
		if !ok {
			return Attrs{}, syscall.ENOENT
		}
		return Attrs{Name: path, Mode: os.FileMode(0644), Inode: id, Size: uint64(len(f.content[id]))}, nil
	}).AnyTimes()
	acc.EXPECT().CreateFileWithGroup(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(path string, _ os.FileMode, _ bool, _ string) (HdfsWriter, error) {
			if f.failCreate > 0 {
				f.failCreate--
				return nil, syscall.EIO
			}
			f.calls = append(f.calls, "CREATE "+path)
			return &fakeWriter{fs: f, id: f.put(path, ""), path: path}, nil
		}).AnyTimes()
	acc.EXPECT().OpenRead(gomock.Any()).DoAndReturn(func(path string) (ReadSeekCloser, error) {
		id, ok := f.ids[path]
		if !ok {
			return nil, syscall.ENOENT
		}
		return &fakeReader{id: id, content: f.content[id]}, nil
	}).AnyTimes()
	acc.EXPECT().Remove(gomock.Any()).DoAndReturn(func(path string) error {
		f.calls = append(f.calls, "REMOVE "+path)
		f.drop(path)
		return nil
	}).AnyTimes()
	acc.EXPECT().Rename2(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(from, to string, _ hdfs.RenameOptions) error {
		f.calls = append(f.calls, "RENAME "+from+" "+to)
		id := f.ids[from]
		f.drop(to)
		delete(f.ids, from)
		f.ids[to] = id
		return nil
	}).AnyTimes()

	fs, err := NewFileSystem([]HdfsAccessor{acc}, "/", []string{"*"}, false, false, NewDefaultRetryPolicy(clock), clock)
	require.NoError(t, err)
	root, err := fs.Root()
	require.NoError(t, err)
	f.root = root.(*DirINode)
	return f
}

// put makes a file as another client would, replacing what the path holds.
func (f *fakeHopsFS) put(path, content string) uint64 {
	f.drop(path)
	f.nextID++
	f.ids[path] = f.nextID
	f.content[f.nextID] = content
	return f.nextID
}

func (f *fakeHopsFS) drop(path string) {
	delete(f.content, f.ids[path])
	delete(f.ids, path)
}

func (f *fakeHopsFS) read(path string) string {
	id, ok := f.ids[path]
	require.True(f.t, ok, "%s is not on HopsFS", path)
	return f.content[id]
}

func (f *fakeHopsFS) create(name string) *FileHandle {
	_, h, err := f.root.Create(nil, &fuse.CreateRequest{Name: name, Flags: fuse.OpenReadWrite | fuse.OpenCreate, Mode: os.FileMode(0644)}, &fuse.CreateResponse{})
	require.NoError(f.t, err)
	return h.(*FileHandle)
}

func (f *fakeHopsFS) write(h *FileHandle, s string) {
	require.NoError(f.t, h.Write(nil, &fuse.WriteRequest{Data: []byte(s), Offset: 0}, &fuse.WriteResponse{}))
}

// savedThenChanged creates name with "old" on HopsFS and leaves its handle open with unsaved "OLD BYTES".
func (f *fakeHopsFS) savedThenChanged(name string) *FileHandle {
	h := f.create(name)
	f.write(h, "old")
	require.NoError(f.t, h.Flush(nil, nil))
	f.write(h, "OLD BYTES")
	f.calls = nil
	return h
}

func TestFlushOfAFileDeletedThroughTheMountUploadsNothing(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	require.NoError(t, f.root.Remove(nil, &fuse.RemoveRequest{Name: "f"}))

	assert.NoError(t, h.Flush(nil, nil))
	assert.NoError(t, h.Release(nil, nil))
	assert.Equal(t, []string{"REMOVE /f"}, f.calls)
	assert.Empty(t, f.ids)
}

func TestFlushOfAFileReplacedThroughTheMountUploadsNothing(t *testing.T) {
	f := newFakeHopsFS(t)
	a := f.savedThenChanged("f")
	b := f.create("f.tmp")
	f.write(b, "new")
	require.NoError(t, b.Flush(nil, nil))
	require.NoError(t, b.Release(nil, nil))
	require.NoError(t, f.root.Rename(nil, &fuse.RenameRequest{OldName: "f.tmp", NewName: "f"}, f.root))
	f.calls = nil

	assert.NoError(t, a.Flush(nil, nil))
	assert.NoError(t, a.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Equal(t, "new", f.read("/f"))
}

// A temporary file: created, deleted while open, written and closed, with no flush in between.
func TestFlushOfANewFileDeletedBeforeItsFirstFlushUploadsNothing(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.create("tmp")
	require.NoError(t, f.root.Remove(nil, &fuse.RemoveRequest{Name: "tmp"}))
	f.write(h, "scratch")
	f.calls = nil

	assert.NoError(t, h.Flush(nil, nil))
	assert.NoError(t, h.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Empty(t, f.ids)
}

func TestFlushOfAFileReplacedByAnotherClientFailsWithESTALE(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.put("/f", "new")

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil), "a second flush of the same changes")
	assert.NoError(t, h.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Equal(t, "new", f.read("/f"))
}

func TestFlushOfAFileDeletedByAnotherClientFailsWithESTALE(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.drop("/f")

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.NoError(t, h.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Empty(t, f.ids)
}

// Every flush makes a new file, so the id to compare with is the one of the last upload.
func TestFlushOfAnUnchangedNameUploadsEveryTime(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	f.write(h, "third save")
	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "third save", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

// The flush removes the path itself before it creates it again: a retry after a failed create
// finds the path absent and must go on.
func TestFlushRetriesAfterItsOwnRemove(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.failCreate = 1

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func (f *fakeHopsFS) openExisting(name, content string) *FileHandle {
	id := f.put("/"+name, content)
	file := f.root.addOrUpdateChildInodeAttrs("unit_test", name, Attrs{Name: name, Mode: os.FileMode(0644), Inode: id, Size: uint64(len(content))}).(*FileINode)
	h, err := file.Open(nil, &fuse.OpenRequest{Flags: fuse.OpenReadWrite}, &fuse.OpenResponse{})
	require.NoError(f.t, err)
	return h.(*FileHandle)
}

func TestFlushOfAnOpenedFileUploads(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.openExisting("f", "old")
	f.write(h, "OLD BYTES")

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func TestFlushOfAnOpenedFileReplacedByAnotherClientFailsWithESTALE(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.openExisting("f", "old")
	f.write(h, "OLD BYTES")
	f.put("/f", "new")

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.NoError(t, h.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Equal(t, "new", f.read("/f"))
}
