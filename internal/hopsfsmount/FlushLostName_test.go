// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeHopsFS answers a mock accessor from a map of paths and gives every created file a new id.
type fakeHopsFS struct {
	t          *testing.T
	root       *DirINode
	nextID     uint64
	ids        map[string]uint64 // path -> file id
	content    map[uint64]string // file id -> bytes of a live file
	dirs       map[string]bool   // folders
	calls      []string
	failCreate int  // creates still to fail with EIO
	noIDs      bool // readers and writers know no file id, as with a namenode that sends none

	afterFailedCreate func() // runs once, when a create has failed
	afterRemove       func() // runs once, when a remove was carried out: its answer is then lost
	afterUpload       func() // runs once, when an upload was completed
	beforeWrite       func() // runs once, when an upload's first bytes arrive
	beforeCreate      func() // runs once, when a create arrives
	beforeRemove      func() // runs once, when a remove arrives
	rejectedRemove    func() // runs once, after a remove was refused with EBUSY and not carried out
	afterRename       func() // runs once, when a rename was carried out and its answer not yet given
	onStat            func(path string)
}

// once returns the hook and clears it.
func once(hook *func()) func() {
	h := *hook
	*hook = nil
	if h == nil {
		return func() {}
	}
	return h
}

type fakeWriter struct {
	fs   *fakeHopsFS
	id   uint64
	path string
}

func (w *fakeWriter) FileId() uint64 {
	if w.fs.noIDs {
		return 0
	}
	return w.id
}
func (w *fakeWriter) Seek(int64) error { return syscall.ENOSYS }
func (w *fakeWriter) Flush() error     { return syscall.ENOSYS }
func (w *fakeWriter) Truncate() error  { return syscall.ENOSYS }

// The namenode finds the file by its id, so a writer of a deleted or replaced file fails.
func (w *fakeWriter) Write(b []byte) (int, error) {
	once(&w.fs.beforeWrite)()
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
	once(&w.fs.afterUpload)()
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
	return newFakeHopsFSWithCache(t, nil)
}

func newFakeHopsFSWithCache(t *testing.T, cache *StagingFileCache) *fakeHopsFS {
	return newFakeHopsFSWith(t, cache, false)
}

// retrying: the mount reaches the fake through FaultTolerantHdfsAccessor, as in production.
func newFakeHopsFSWith(t *testing.T, cache *StagingFileCache, retrying bool) *fakeHopsFS {
	originalCache := StagingCache
	t.Cleanup(func() {
		if cache != nil {
			cache.Shutdown()
		}
		StagingCache = originalCache
	})
	StagingCache = cache

	f := &fakeHopsFS{t: t, nextID: 100, ids: map[string]uint64{}, content: map[uint64]string{}, dirs: map[string]bool{}}
	ctrl := gomock.NewController(t)
	clock := &MockClock{}
	acc := NewMockHdfsAccessor(ctrl)
	acc.EXPECT().TryReserve().Return(true).AnyTimes()
	acc.EXPECT().Close().Return(nil).AnyTimes()
	acc.EXPECT().CheckAccess(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	acc.EXPECT().Stat(gomock.Any()).DoAndReturn(func(name string) (Attrs, error) {
		if f.onStat != nil {
			f.onStat(name)
		}
		if f.dirs[name] {
			return Attrs{Name: path.Base(name), Mode: os.ModeDir | os.FileMode(0755)}, nil
		}
		id, ok := f.ids[name]
		if !ok {
			return Attrs{}, syscall.ENOENT
		}
		return Attrs{Name: path.Base(name), Mode: os.FileMode(0644), Inode: id, Size: uint64(len(f.content[id]))}, nil
	}).AnyTimes()
	acc.EXPECT().CreateFileWithGroup(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(name string, _ os.FileMode, overwrite bool, _ string) (HdfsWriter, error) {
			once(&f.beforeCreate)()
			if parent := path.Dir(name); parent != "/" && !f.dirs[parent] {
				return nil, syscall.ENOENT
			}
			if _, exists := f.ids[name]; exists && !overwrite {
				return nil, syscall.EEXIST
			}
			if f.failCreate > 0 {
				f.failCreate--
				once(&f.afterFailedCreate)()
				return nil, syscall.EIO
			}
			f.calls = append(f.calls, "CREATE "+name)
			return &fakeWriter{fs: f, id: f.put(name, ""), path: name}, nil
		}).AnyTimes()
	acc.EXPECT().OpenRead(gomock.Any()).DoAndReturn(func(path string) (ReadSeekCloser, error) {
		id, ok := f.ids[path]
		if !ok {
			return nil, syscall.ENOENT
		}
		if f.noIDs {
			return &fakeReader{content: f.content[id]}, nil
		}
		return &fakeReader{id: id, content: f.content[id]}, nil
	}).AnyTimes()
	acc.EXPECT().Remove(gomock.Any()).DoAndReturn(func(path string) error {
		once(&f.beforeRemove)()
		if _, ok := f.ids[path]; !ok {
			return syscall.ENOENT
		}
		if f.rejectedRemove != nil {
			once(&f.rejectedRemove)()
			return syscall.EBUSY
		}
		f.calls = append(f.calls, "REMOVE "+path)
		f.drop(path)
		if f.afterRemove != nil {
			once(&f.afterRemove)()
			return syscall.EIO
		}
		return nil
	}).AnyTimes()
	acc.EXPECT().Rename2(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(from, to string, _ hdfs.RenameOptions) error {
		f.calls = append(f.calls, "RENAME "+from+" "+to)
		if f.dirs[from] {
			delete(f.dirs, from)
			f.dirs[to] = true
			for path, id := range f.ids {
				if below, ok := strings.CutPrefix(path, from+"/"); ok {
					delete(f.ids, path)
					f.ids[to+"/"+below] = id
				}
			}
		} else {
			id := f.ids[from]
			f.drop(to)
			delete(f.ids, from)
			f.ids[to] = id
		}
		once(&f.afterRename)()
		return nil
	}).AnyTimes()

	var accessor HdfsAccessor = acc
	if retrying {
		accessor = NewFaultTolerantHdfsAccessor(acc, NewDefaultRetryPolicy(clock))
	}
	fs, err := NewFileSystem([]HdfsAccessor{accessor}, "/", []string{"*"}, false, false, NewDefaultRetryPolicy(clock), clock)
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
	f.afterRename = func() {
		assert.False(t, a.File.pathMutex.TryLock(), "the rename holds the path lock of the file it replaces")
	}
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
	assert.False(t, h.File.isDirty, "the refused changes end with the last handle")
}

func TestFlushOfAFileDeletedByAnotherClientMakesItAgain(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.drop("/f")

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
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

// A retry after a failed create finds the path absent and goes on.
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

// Another client makes the file between a failed create and the retry.
func TestFlushRetryLeavesAFileAnotherClientMadeAfterAFailedCreate(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.failCreate = 1
	f.afterFailedCreate = func() { f.put("/f", "new") }

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.Equal(t, []string{"REMOVE /f"}, f.calls)
	assert.Equal(t, "new", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

// The failed create ends the flush, and another client makes the file before the next fsync.
func TestFlushAfterAFailedFlushLeavesAFileAnotherClientMadeSince(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.failCreate = 1000
	require.Error(t, h.Flush(nil, nil))
	f.failCreate = 0
	f.put("/f", "new")
	f.calls = nil

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.Empty(t, f.calls)
	assert.Equal(t, "new", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func TestFlushRetryAfterALostRemoveAnswerLeavesAFileAnotherClientMadeSince(t *testing.T) {
	f := newFakeHopsFSWith(t, nil, true)
	h := f.savedThenChanged("f")
	f.afterRemove = func() { f.put("/f", "new") }

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.Equal(t, []string{"REMOVE /f"}, f.calls)
	assert.Equal(t, "new", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func TestFlushRetryAfterALostRemoveAnswerUploads(t *testing.T) {
	f := newFakeHopsFSWith(t, nil, true)
	h := f.savedThenChanged("f")
	f.afterRemove = func() {}

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

// A new file that no write followed: its close completes it on HopsFS.
func TestFlushOfAnEmptyNewFileReplacedByAnotherClientFailsWithESTALE(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.create("f")
	f.put("/f", "new")
	f.calls = nil

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.NoError(t, h.Release(nil, nil))
	assert.Empty(t, f.calls)
	assert.Equal(t, "new", f.read("/f"))
}

// Without a file id there is nothing to compare, and the flush uploads as it did before.
func TestFlushWithoutAFileIdUploads(t *testing.T) {
	f := newFakeHopsFS(t)
	f.noIDs = true
	h := f.savedThenChanged("f")
	f.put("/f", "new")

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func TestStagingCopyIsCachedAfterItsUpload(t *testing.T) {
	f := newFakeHopsFSWithCache(t, NewStagingFileCache(10))
	h := f.savedThenChanged("f")

	require.NoError(t, h.Flush(nil, nil))
	require.NoError(t, h.Release(nil, nil))
	assert.True(t, StagingCache.Contains("/f"))
}

// Another client replaces the file between the upload and the stat that follows it.
func TestStagingCopyOfAFileReplacedRightAfterItsUploadIsNotCached(t *testing.T) {
	f := newFakeHopsFSWithCache(t, NewStagingFileCache(10))
	h := f.savedThenChanged("f")
	f.afterUpload = func() { f.put("/f", "NEW BYTES") }

	require.NoError(t, h.Flush(nil, nil))
	require.NoError(t, h.Release(nil, nil))
	assert.False(t, StagingCache.Contains("/f"))
	assert.Equal(t, "NEW BYTES", f.read("/f"))
}

// The file that replaced the cached one has its size and its mtime, and other bytes.
func TestCachedStagingCopyIsNotTakenForAFileWithAnotherId(t *testing.T) {
	f := newFakeHopsFSWithCache(t, NewStagingFileCache(10))
	h := f.savedThenChanged("f")
	require.NoError(t, h.Flush(nil, nil))
	require.NoError(t, h.Release(nil, nil))
	require.True(t, StagingCache.Contains("/f"))
	replacement := f.put("/f", "NEW BYTES")

	reopened, err := h.File.Open(nil, &fuse.OpenRequest{Flags: fuse.OpenReadWrite}, &fuse.OpenResponse{})
	require.NoError(t, err)
	read := &fuse.ReadResponse{Data: make([]byte, 64)}
	require.NoError(t, reopened.(*FileHandle).Read(nil, &fuse.ReadRequest{Offset: 0, Size: 64}, read))
	assert.Equal(t, "NEW BYTES", string(read.Data))
	assert.Equal(t, replacement, h.File.stagedFileID.Load())
	assert.NoError(t, reopened.(*FileHandle).Release(nil, nil))
}

// Another client makes the file between the flush's remove and its create.
func TestFlushLeavesAFileAnotherClientMadeAfterItsRemove(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.beforeCreate = func() { f.put("/f", "new") }

	assert.Equal(t, syscall.ESTALE, h.Flush(nil, nil))
	assert.Equal(t, []string{"REMOVE /f"}, f.calls)
	assert.Equal(t, "new", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}

// A flush that arrives while the rename has not moved the node yet waits for it.
func TestFlushBesideARenameThroughTheMountUploadsUnderTheNewName(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	flushed := make(chan error, 1)
	var statted []string
	f.onStat = func(path string) { statted = append(statted, path) }
	f.afterRename = func() {
		assert.False(t, h.File.pathMutex.TryLock(), "the rename holds the file's path lock")
		go func() { flushed <- h.Flush(nil, nil) }()
		time.Sleep(50 * time.Millisecond) // lets the flush reach the path lock the rename holds
	}

	require.NoError(t, f.root.Rename(nil, &fuse.RenameRequest{OldName: "f", NewName: "g"}, f.root))
	select {
	case err := <-flushed:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the flush did not finish")
	}
	assert.NotContains(t, statted, "/f")
	assert.Equal(t, "OLD BYTES", f.read("/g"))
	assert.NoError(t, h.Release(nil, nil))
}

// The file is deleted through the mount while its flush uploads: the retry must not make it again.
func TestFlushOfAFileDeletedThroughTheMountDuringItsUploadLeavesItDeleted(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.beforeWrite = func() {
		require.NoError(t, f.root.Remove(nil, &fuse.RemoveRequest{Name: "f"}))
	}

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, []string{"REMOVE /f", "CREATE /f", "REMOVE /f"}, f.calls)
	assert.Empty(t, f.ids)
	assert.NoError(t, h.Release(nil, nil))
}

// savedThenChangedIn is savedThenChanged for a file f in a new folder /d.
func (f *fakeHopsFS) savedThenChangedIn() *FileHandle {
	f.dirs["/d"] = true
	node, err := f.root.Lookup(nil, "d")
	require.NoError(f.t, err)
	_, handle, err := node.(*DirINode).Create(nil, &fuse.CreateRequest{Name: "f", Flags: fuse.OpenReadWrite | fuse.OpenCreate, Mode: os.FileMode(0644)}, &fuse.CreateResponse{})
	require.NoError(f.t, err)
	h := handle.(*FileHandle)
	f.write(h, "old")
	require.NoError(f.t, h.Flush(nil, nil))
	f.write(h, "OLD BYTES")
	f.calls = nil
	return h
}

// The folder is renamed through the mount between the flush's remove and its create: the flush
// creates the file under the folder's new name.
func TestFlushWhoseFolderIsRenamedThroughTheMountAfterItsRemoveUploadsUnderTheNewName(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChangedIn()
	f.beforeCreate = func() {
		require.NoError(t, f.root.Rename(nil, &fuse.RenameRequest{OldName: "d", NewName: "e"}, f.root))
	}

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/e/f"))
	assert.NoError(t, h.Release(nil, nil))
}

// Accepted: a rename of a folder above the file does not hold the file's path lock. The flush
// gives up when the folder's node has not moved after a few attempts.
func TestFlushBesideARenameOfItsFolderThroughTheMountFails(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChangedIn()
	var flushErr error
	f.afterRename = func() { flushErr = h.Flush(nil, nil) }

	require.NoError(t, f.root.Rename(nil, &fuse.RenameRequest{OldName: "d", NewName: "e"}, f.root))
	assert.Equal(t, syscall.ENOENT, flushErr)
	assert.Equal(t, "old", f.read("/e/f"))
	assert.NoError(t, h.Release(nil, nil))
}

func TestFlushRetryAfterARefusedRemoveUploads(t *testing.T) {
	f := newFakeHopsFS(t)
	h := f.savedThenChanged("f")
	f.rejectedRemove = func() {}

	assert.NoError(t, h.Flush(nil, nil))
	assert.Equal(t, "OLD BYTES", f.read("/f"))
	assert.NoError(t, h.Release(nil, nil))
}
