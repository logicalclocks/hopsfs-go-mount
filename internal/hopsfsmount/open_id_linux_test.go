// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// A file's name goes to another file while the mount opens it, or copies it for its first write.
// The cases need the change at one point inside the mount, and the kernel locks a file during a
// write, so they call the mount's nodes and not a kernel mount. HopsFS is a real one
// (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hookedAccessor runs beforeOpen once, right before the next open on HopsFS: the mount has
// already chosen the path. It runs afterRename once, when HopsFS has made a rename and the mount
// does not know it yet, and afterList once, when HopsFS has answered a listing and the mount has not
// used the answer yet. It runs afterOpen once, right after an open, and beforeStat once in place of
// the next status: an error of it is the answer. stats counts the calls for a status.
type hookedAccessor struct {
	HdfsAccessor
	beforeOpen, afterOpen, afterRename, afterList atomic.Pointer[func()]
	beforeStat                                    atomic.Pointer[func() error]
	beforeChange                                  atomic.Pointer[func()] // once, right before a delete or a rename
	stats                                         atomic.Int32
	onCheck                                       atomic.Pointer[func(p string, answered bool)] // around each access check
}

func (h *hookedAccessor) Stat(p string) (Attrs, error) {
	h.stats.Add(1)
	if hook := h.beforeStat.Swap(nil); hook != nil {
		if err := (*hook)(); err != nil {
			return Attrs{}, err
		}
	}
	return h.HdfsAccessor.Stat(p)
}

func (h *hookedAccessor) ReadDir(p string) ([]Attrs, error) {
	list, err := h.HdfsAccessor.ReadDir(p)
	if hook := h.afterList.Swap(nil); hook != nil && err == nil {
		(*hook)()
	}
	return list, err
}

func (h *hookedAccessor) CheckAccess(p string, mode os.FileMode) error {
	hook := h.onCheck.Load()
	if hook != nil {
		(*hook)(p, false)
	}
	err := h.HdfsAccessor.CheckAccess(p, mode)
	if hook != nil {
		(*hook)(p, true)
	}
	return err
}

func (h *hookedAccessor) Remove(p string) error {
	if hook := h.beforeChange.Swap(nil); hook != nil {
		(*hook)()
	}
	return h.HdfsAccessor.Remove(p)
}

func (h *hookedAccessor) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
	if hook := h.beforeChange.Swap(nil); hook != nil {
		(*hook)()
	}
	err := h.HdfsAccessor.Rename2(oldPath, newPath, options)
	if hook := h.afterRename.Swap(nil); hook != nil && err == nil {
		(*hook)()
	}
	return err
}

func (h *hookedAccessor) OpenRead(p string) (ReadSeekCloser, error) {
	if hook := h.beforeOpen.Swap(nil); hook != nil {
		(*hook)()
	}
	reader, err := h.HdfsAccessor.OpenRead(p)
	if hook := h.afterOpen.Swap(nil); hook != nil && err == nil {
		(*hook)()
	}
	return reader, err
}

type nodeEnv struct {
	t    *testing.T
	acc  *hookedAccessor
	root *DirINode
	dir  string       // the root on HopsFS
	ext  *hdfs.Client // another HopsFS client
}

var ctx = context.Background()

// withNodes runs fn with a file of 4 KB, which HopsFS keeps in its database, and with one in
// blocks. staging: the mount keeps local copies of small files, as it does by default.
func withNodes(t *testing.T, staging bool, fn func(e *nodeEnv, size int)) {
	for _, size := range []int{4096, 100 * 1024} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			cache := StagingCache
			StagingCache = nil
			if staging {
				StagingCache = NewStagingFileCache(16)
			}
			t.Cleanup(func() {
				if StagingCache != nil {
					StagingCache.Shutdown()
				}
				StagingCache = cache
			})
			require.NoError(t, InitConnectionUser())
			tls, err := testTLSEnabled()
			require.NoError(t, err)
			connect := func() HdfsAccessor {
				acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tls, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
				require.NoError(t, err)
				require.NoError(t, acc.EnsureConnected())
				return acc
			}
			ext := connect().(*HdfsAccessorImpl).MetadataClient
			dir := path.Join("/", os.Getenv("HOPSFS_TEST_DIR"), fmt.Sprintf("names-%d", time.Now().UnixNano()))
			require.NoError(t, ext.Mkdir(dir, 0755))
			t.Cleanup(func() { ext.RemoveAll(dir) })
			acc := &hookedAccessor{HdfsAccessor: connect()}
			filesystem, err := NewFileSystem([]HdfsAccessor{acc}, dir, []string{"*"}, false, false, NewDefaultRetryPolicy(WallClock{}), WallClock{})
			require.NoError(t, err)
			root, err := filesystem.Root()
			require.NoError(t, err)
			fn(&nodeEnv{t: t, acc: acc, root: root.(*DirINode), dir: dir, ext: ext}, size)
		})
	}
}

// put makes the file on HopsFS through the other client, over one that is there.
func (e *nodeEnv) put(name, content string) {
	temp := path.Join(e.dir, name+".tmp-ext")
	w, err := e.ext.Create(temp)
	require.NoError(e.t, err)
	_, err = io.WriteString(w, content)
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
	require.NoError(e.t, e.ext.Rename(temp, path.Join(e.dir, name)))
}

func (e *nodeEnv) onHopsFS(name string) string {
	b, err := e.ext.ReadFile(path.Join(e.dir, name))
	require.NoError(e.t, err)
	return string(b)
}

func (e *nodeEnv) lookup(name string) *FileINode {
	node, err := e.root.Lookup(ctx, name)
	require.NoError(e.t, err)
	return node.(*FileINode)
}

func (e *nodeEnv) open(file *FileINode, flags fuse.OpenFlags) (*FileHandle, error) {
	h, err := file.Open(ctx, &fuse.OpenRequest{Flags: flags}, &fuse.OpenResponse{})
	if err != nil {
		return nil, err
	}
	return h.(*FileHandle), nil
}

func (e *nodeEnv) rename(from, to string) {
	e.lookup(from)
	require.NoError(e.t, e.root.Rename(ctx, &fuse.RenameRequest{OldName: from, NewName: to}, e.root))
}

func (e *nodeEnv) read(h *FileHandle, size int) string {
	resp := &fuse.ReadResponse{Data: make([]byte, 0, size)}
	require.NoError(e.t, h.Read(ctx, &fuse.ReadRequest{Size: size}, resp))
	return string(resp.Data)
}

func (e *nodeEnv) write(h *FileHandle, data string) error {
	return h.Write(ctx, &fuse.WriteRequest{Data: []byte(data)}, &fuse.WriteResponse{})
}

func (e *nodeEnv) close(h *FileHandle) {
	require.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}))
	require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
}

// stat is the size that the mount gives once its cached attributes are too old.
func (e *nodeEnv) stat(file *FileINode) (uint64, error) {
	file.InvalidateMetadataCache()
	var a fuse.Attr
	err := file.Attr(ctx, &a)
	return a.Size, err
}

func (e *nodeEnv) beforeNextOpen(hook func()) { e.acc.beforeOpen.Store(&hook) }

func same(t *testing.T, want, got, what string) {
	t.Helper()
	assert.True(t, want == got, "%s: %d bytes, first %.8q, and not %d, first %.8q", what, len(got), got, len(want), want)
}

// The first write copies the file, and its name goes to another file right before the copy opens it.
func TestAFirstWriteCopiesTheFileThatIsOpen(t *testing.T) {
	for _, change := range []string{"renamed away", "replaced", "deleted", "replaced by another client"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				old, saved := strings.Repeat("o", size), strings.Repeat("s", size+1)
				changed := "new" + old[3:]
				e.put("f", old)
				h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
				require.NoError(t, err)
				e.beforeNextOpen(func() {
					switch change {
					case "renamed away":
						e.rename("f", "f.bak")
						e.put("f", saved)
					case "replaced": // it waits for the write's lock first, and then goes on
						e.put("g", saved)
						e.rename("g", "f")
					case "deleted":
						require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
						e.put("f", saved)
					default:
						e.put("f", saved)
					}
				})
				err = e.write(h, "new")
				if change == "replaced by another client" {
					assert.Equal(t, syscall.ESTALE, err)
					assert.Equal(t, syscall.ESTALE, e.write(h, "new"), "the next write too")
					changed = old
				} else {
					require.NoError(t, err)
				}
				same(t, changed, e.read(h, size+1), "the program reads")
				e.close(h)
				same(t, saved, e.onHopsFS("f"), "f on HopsFS")
				if change == "renamed away" {
					same(t, changed, e.onHopsFS("f.bak"), "f.bak on HopsFS")
				}
			})
		})
	}
}

// Another client saves over the file between the kernel's lookup and the open. One that only reads
// takes the new file. An open for writing needs the new file's size in the kernel, so it has to look
// the name up again.
func TestAnOpenThatFindsAnotherFile(t *testing.T) {
	for _, cached := range []bool{false, true} {
		for _, pageCache := range []bool{false, true} {
			for _, flags := range []fuse.OpenFlags{fuse.OpenReadOnly, fuse.OpenReadWrite} {
				t.Run(fmt.Sprintf("cached=%v pageCache=%v %v", cached, pageCache, flags), func(t *testing.T) {
					enabled := EnablePageCache
					EnablePageCache = pageCache
					t.Cleanup(func() { EnablePageCache = enabled })
					withNodes(t, true, func(e *nodeEnv, size int) { openAnother(e, size, cached, flags) })
				})
			}
		}
	}
}

func openAnother(e *nodeEnv, size int, cached bool, flags fuse.OpenFlags) {
	t, saved := e.t, strings.Repeat("s", size+1)
	e.put("f", strings.Repeat("o", size))
	if cached {
		h, err := e.open(e.lookup("f"), fuse.OpenReadOnly)
		require.NoError(t, err)
		e.close(h)
		require.True(t, StagingCache.Contains(path.Join(e.dir, "f")))
	}
	file := e.lookup("f")
	e.put("f", saved)
	h, err := e.open(file, flags)
	if flags.IsReadOnly() {
		require.NoError(t, err)
		same(t, saved, e.read(h, size+2), "the program reads")
		assert.EqualValues(t, size+1, file.attrs().Size)
		_, err = e.open(file, fuse.OpenReadWrite)
		require.Equal(t, syscall.ESTALE, err, "a writer beside it does not share the file")
		e.close(h)
		_, err = e.open(file, fuse.OpenReadWrite)
		require.Equal(t, syscall.ESTALE, err, "nor one after it: the kernel has not asked for the size")
	} else {
		require.Equal(t, syscall.ESTALE, err)
	}
	again := e.lookup("f")
	assert.False(t, again == file, "a node of its own for the new file")
	h, err = e.open(again, flags)
	require.NoError(t, err)
	same(t, saved, e.read(h, size+2), "the program reads")
	assert.EqualValues(t, size+1, again.attrs().Size)
	e.close(h)
	same(t, saved, e.onHopsFS("f"), "f on HopsFS")
}

// A save by rename through this mount: the kernel asks for the open file's size when HopsFS has the new
// file under the name, and the mount has not marked the old one as replaced yet.
func TestAStatDuringARenameKeepsTheOpenFilesSize(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		e.put("g", strings.Repeat("s", size+1000))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		stat := func() uint64 {
			size, err := e.stat(file)
			require.NoError(t, err)
			return size
		}
		var during uint64
		hook := func() { during = stat() }
		e.acc.afterRename.Store(&hook)
		e.rename("g", "f")
		assert.EqualValues(t, size, during, "during the rename")
		assert.EqualValues(t, size, stat(), "after it")
		e.close(h)
		assert.EqualValues(t, size+1000, e.lookup("f").attrs().Size, "the name is the new file's")
	})
}

// HopsFS answers a listing. Then another client saves over a file in it, and a program here opens the
// new one. The mount uses the listing's old answer after that, and the file is deleted or replaced
// here before the program's close: the close brings nothing back.
func TestAListingOlderThanTheOpenKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				saved := strings.Repeat("s", size+1)
				e.put("f", strings.Repeat("o", size))
				e.put("g", "content of g")
				file := e.lookup("f")
				var h *FileHandle
				hook := func() {
					e.put("f", saved)
					_, err := e.stat(file)
					require.NoError(t, err)
					h, err = e.open(file, fuse.OpenReadWrite)
					require.NoError(t, err)
				}
				e.acc.afterList.Store(&hook)
				_, err := e.root.ReadDirAll(ctx)
				require.NoError(t, err)
				require.NoError(t, e.write(h, "new"))
				if change == "deleted" {
					require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
				} else {
					e.rename("g", "f")
				}
				same(t, "new"+saved[3:], e.read(h, size+2), "the program reads")
				e.close(h)
				if change == "deleted" {
					_, err = e.ext.Stat(path.Join(e.dir, "f"))
					assert.ErrorIs(t, err, os.ErrNotExist, "f on HopsFS")
				} else {
					same(t, "content of g", e.onHopsFS("f"), "f on HopsFS")
				}
			})
		})
	}
}

// writtenThenGone ends a case: the program has written to the file, which is deleted or replaced here
// before the close. The close brings nothing back.
func (e *nodeEnv) writtenThenGone(h *FileHandle, change string) {
	if change == "deleted" {
		require.NoError(e.t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
	} else {
		e.put("g", "content of g")
		e.rename("g", "f")
	}
	e.close(h)
	if change == "deleted" {
		_, err := e.ext.Stat(path.Join(e.dir, "f"))
		assert.ErrorIs(e.t, err, os.ErrNotExist, "f on HopsFS")
	} else {
		same(e.t, "content of g", e.onHopsFS("f"), "f on HopsFS")
	}
}

// One status of a file fails while a program has it open. That tells nothing about its name.
func TestAFailedStatKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadWrite)
				require.NoError(t, err)
				refuse := func() error { return syscall.EPERM }
				e.acc.beforeStat.Store(&refuse)
				_, err = e.stat(file)
				require.Equal(t, syscall.EPERM, err)
				require.NoError(t, e.write(h, "new"))
				e.writtenThenGone(h, change)
			})
		})
	}
}

// A status is on its way to HopsFS when the program's first write starts. Another client saves over the
// file while the write copies it, so the status is of the new file.
func TestAStatDuringTheFirstWriteKeepsTheFilesNode(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				if size > 4096 {
					e.t.Skip("the save deletes the old blocks, and the datanodes may drop them before the copy has read them")
				}
				e.put("f", strings.Repeat("o", size))
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadWrite)
				require.NoError(t, err)
				asked, copying, answered := make(chan struct{}), make(chan struct{}), make(chan struct{})
				late := func() error { close(asked); <-copying; return nil }
				e.acc.beforeStat.Store(&late)
				var told uint64
				go func() { told, _ = e.stat(file); close(answered) }()
				<-asked
				save := func() {
					e.put("f", strings.Repeat("s", size+1000))
					close(copying)
					select {
					case <-answered:
					case <-time.After(time.Second): // it waits for this write
					}
				}
				e.acc.afterOpen.Store(&save)
				require.NoError(t, e.write(h, "new"))
				<-answered
				assert.EqualValues(t, size, told, "the size of the program's file")
				e.writtenThenGone(h, change)
			})
		})
	}
}

// A reader's file is replaced by another client, and the kernel cannot forget the name yet. After the
// reader's close the mount still gets an open of the old node for writing, and has the kernel look again.
func TestAnOpenOfANodeThatLeftItsFolder(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", strings.Repeat("s", size+1))
		_, err = e.stat(file)
		require.NoError(t, err)
		e.close(h)
		now, err := e.stat(file)
		require.NoError(t, err)
		require.EqualValues(t, size+1, now)
		_, err = e.open(file, fuse.OpenReadWrite)
		require.Equal(t, syscall.ESTALE, err)
		again := e.lookup("f")
		require.False(t, again == file)
		h, err = e.open(again, fuse.OpenReadWrite)
		require.NoError(t, err)
		require.NoError(t, e.write(h, "new"))
		e.writtenThenGone(h, "deleted")
	})
}

// openInMovedFolder has a program open d/f, and moves d to away here while a stat of the file is on its
// way to HopsFS: the file leaves its folder.
func (e *nodeEnv) openInMovedFolder(size int) (*DirINode, *FileINode, *FileHandle) {
	require.NoError(e.t, e.ext.Mkdir(path.Join(e.dir, "d"), 0755))
	e.put("d/f", strings.Repeat("o", size))
	node, err := e.root.Lookup(ctx, "d")
	require.NoError(e.t, err)
	dir := node.(*DirINode)
	node, err = dir.Lookup(ctx, "f")
	require.NoError(e.t, err)
	file := node.(*FileINode)
	require.True(e.t, file.Register()) // as the kernel does: a node that it does not hold is dropped
	h, err := e.open(file, fuse.OpenReadWrite)
	require.NoError(e.t, err)
	move := func() error {
		return e.root.Rename(ctx, &fuse.RenameRequest{OldName: "d", NewName: "away"}, e.root)
	}
	e.acc.beforeStat.Store(&move)
	held, err := e.stat(file)
	require.NoError(e.t, err)
	assert.EqualValues(e.t, size, held)
	return dir, file, h
}

// The folder of an open file gets another name here while a status of the file is on its way, so HopsFS
// finds nothing under the old path. The program's file is there all the same, and takes its write.
func TestAStatDuringARenameOfTheFolder(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		dir, _, h := e.openInMovedFolder(size)
		require.NoError(t, e.write(h, "new"))
		require.NoError(t, dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
		e.close(h)
		_, err := e.ext.Stat(path.Join(e.dir, "away/f"))
		assert.ErrorIs(t, err, os.ErrNotExist, "f on HopsFS")
	})
}

// The same file is deleted, renamed or saved over here while its first write asks HopsFS for it or
// copies it. The close brings no deleted file back, and writes over no other one.
func TestAChangeDuringTheFirstWriteInAMovedFolder(t *testing.T) {
	for _, c := range []struct{ change, at string }{
		{"deleted", "status"}, {"deleted", "open"}, {"deleted", "copy"}, {"renamed", "copy"}, {"replaced", "copy"},
	} {
		t.Run(c.change+" at the "+c.at, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				if size > 4096 && c.change != "renamed" {
					e.t.Skip("the datanodes may drop the deleted blocks before the copy has read them")
				}
				dir, _, h := e.openInMovedFolder(size)
				change := func() {
					_, err := dir.Lookup(ctx, "f")
					require.NoError(e.t, err)
					switch c.change {
					case "deleted":
						err = dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
					case "renamed":
						err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "h"}, dir)
					case "replaced":
						e.put("away/g", "content of g")
						_, err = dir.Lookup(ctx, "g")
						require.NoError(e.t, err)
						err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "g", NewName: "f"}, dir)
					}
					require.NoError(e.t, err)
				}
				atStatus := func() error { change(); return nil }
				switch c.at {
				case "status":
					e.acc.beforeStat.Store(&atStatus)
				case "open":
					e.beforeNextOpen(change)
				case "copy":
					e.acc.afterOpen.Store(&change)
				}
				require.NoError(e.t, e.write(h, "new"))
				e.close(h)
				if c.change == "replaced" {
					same(e.t, "content of g", e.onHopsFS("away/f"), "f on HopsFS")
					return
				}
				_, err := e.ext.Stat(path.Join(e.dir, "away/f"))
				assert.ErrorIs(e.t, err, os.ErrNotExist, "f on HopsFS")
				if c.change == "renamed" {
					same(e.t, "new"+strings.Repeat("o", size-3), e.onHopsFS("away/h"), "h on HopsFS")
				}
			})
		})
	}
}

// A delete or a rename of the same file's name is on its way to HopsFS when the first write starts. It
// has not found the file, so the write is refused, and the close changes nothing on HopsFS.
func TestAFirstWriteDuringAChangeInAMovedFolder(t *testing.T) {
	for _, change := range []string{"deleted", "renamed", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				dir, _, h := e.openInMovedFolder(size)
				e.put("away/g", "content of g")
				write := func() { assert.Equal(e.t, syscall.ESTALE, e.write(h, "new")) }
				e.acc.beforeChange.Store(&write)
				var err error
				switch change {
				case "deleted":
					err = dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
				case "renamed":
					err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "h"}, dir)
				case "replaced":
					err = dir.Rename(ctx, &fuse.RenameRequest{OldName: "g", NewName: "f"}, dir)
				}
				require.NoError(e.t, err)
				assert.Error(e.t, e.write(h, "new"), "a write after the change")
				e.close(h)
				if change == "replaced" {
					same(e.t, "content of g", e.onHopsFS("away/f"), "f on HopsFS")
					return
				}
				_, err = e.ext.Stat(path.Join(e.dir, "away/f"))
				assert.ErrorIs(e.t, err, os.ErrNotExist, "f on HopsFS")
				if change == "renamed" {
					same(e.t, strings.Repeat("o", size), e.onHopsFS("away/h"), "h on HopsFS")
				}
			})
		})
	}
}

// A lookup of the same file's name is on its way when the first write starts, and fails after it. The
// file keeps its name, so its delete is final.
func TestALookupThatFailsDuringTheFirstWrite(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		dir, _, h := e.openInMovedFolder(size)
		late := func() error {
			require.NoError(e.t, e.write(h, "new"))
			return syscall.ENOENT
		}
		e.acc.beforeStat.Store(&late)
		_, err := dir.Lookup(ctx, "f")
		require.Equal(e.t, syscall.ENOENT, err)
		require.NoError(e.t, dir.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
		e.close(h)
		_, err = e.ext.Stat(path.Join(e.dir, "away/f"))
		assert.ErrorIs(e.t, err, os.ErrNotExist, "f on HopsFS")
	})
}

// The kernel sends a CREATE for a name that its lookup did not find. The open file that had the name
// got it back in between, so the kernel has to look again, and the file is not touched.
func TestACreateOfANameThatAnOpenFileGotBack(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		require.True(e.t, file.Register())
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(e.t, err)
		inode := file.attrs().Inode
		require.NoError(e.t, e.ext.Rename(path.Join(e.dir, "f"), path.Join(e.dir, "away")))
		_, err = e.stat(file)
		require.NoError(e.t, err)
		_, err = e.root.Lookup(ctx, "f")
		require.Equal(e.t, syscall.ENOENT, err)
		require.NoError(e.t, e.ext.Rename(path.Join(e.dir, "away"), path.Join(e.dir, "f")))
		require.NoError(e.t, e.write(h, "new"))
		_, _, err = e.root.Create(ctx, &fuse.CreateRequest{Name: "f", Mode: 0644, Flags: fuse.OpenReadWrite | fuse.OpenCreate}, &fuse.CreateResponse{})
		require.Equal(e.t, syscall.ESTALE, err)
		assert.True(e.t, e.lookup("f") == file, "the name is not the open file's")
		assert.Equal(e.t, inode, file.attrs().Inode)
		e.close(h)
		same(e.t, "new"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// Another client saves over the same file before its first write. The write is refused, and the name
// is the new file's.
func TestARefusedFirstWriteLeavesTheNameToTheNewFile(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		dir, file, h := e.openInMovedFolder(size)
		e.put("away/f", "content of the other client")
		require.Equal(e.t, syscall.ESTALE, e.write(h, "new"))
		again, err := dir.Lookup(ctx, "f")
		require.NoError(e.t, err)
		assert.False(e.t, again == fs.Node(file), "the lookup gives the old file")
		e.close(h)
		same(e.t, "content of the other client", e.onHopsFS("away/f"), "f on HopsFS")
	})
}

// A program holds a file that another client changes. The first lookup of the name gives what HopsFS has,
// also after a listing, whose attributes live longer than a status.
func TestALookupOfAHeldFilesName(t *testing.T) {
	for _, change := range []string{"deleted", "saved over", "saved over and listed"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				if change == "saved over and listed" {
					_, err := e.root.ReadDirAll(ctx)
					require.NoError(t, err)
				}
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadOnly)
				require.NoError(t, err)
				if change == "deleted" {
					require.NoError(t, e.ext.Remove(path.Join(e.dir, "f")))
				} else {
					e.put("f", strings.Repeat("s", size+1))
				}
				if change == "saved over and listed" {
					_, err := e.root.ReadDirAll(ctx)
					require.NoError(t, err)
				} else {
					file.InvalidateMetadataCache()
				}
				node, err := e.root.Lookup(ctx, "f")
				if change == "deleted" {
					assert.Equal(t, syscall.ENOENT, err)
				} else {
					require.NoError(t, err)
					var a fuse.Attr
					require.NoError(t, node.Attr(ctx, &a))
					assert.EqualValues(t, size+1, a.Size)
				}
				same(t, strings.Repeat("o", size), e.read(h, size+1), "the program reads")
				e.close(h)
			})
		})
	}
}

// A lookup holds the folder. So it does not wait for a held file that is busy, such as with the copy for
// its first write, which takes long for a large file.
func TestALookupDoesNotWaitForABusyFile(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(t, err)
		looked := make(chan error, 1)
		copying := func() {
			file.InvalidateMetadataCache()
			go func() { _, err := e.root.Lookup(ctx, "f"); looked <- err }()
			select {
			case err := <-looked:
				assert.NoError(t, err)
			case <-time.After(20 * time.Second):
				assert.Fail(t, "the lookup waits for the copy")
			}
		}
		e.acc.afterOpen.Store(&copying)
		require.NoError(t, e.write(h, "new"))
		e.close(h)
	})
}

// Another client saves over a file that a program reads, and the program asks for its size at each
// read. The mount asks HopsFS once for as long as attributes live, and has the kernel forget the name once.
func TestAHeldFileAsksHopsFSNoMoreThanAnother(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		var forgotten atomic.Int32
		e.root.FileSystem.invalidateEntry = func(fs.Node, string) error { forgotten.Add(1); return nil }
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		e.put("f", strings.Repeat("s", size+1))
		file.InvalidateMetadataCache()
		e.acc.stats.Store(0)
		start := time.Now()
		for i := 0; i < 100; i++ {
			var a fuse.Attr
			require.NoError(t, file.Attr(ctx, &a))
			require.EqualValues(t, size, a.Size)
		}
		assert.LessOrEqual(t, e.acc.stats.Load(), 1+int32(time.Since(start)/CacheAttrsTimeDuration), "calls to HopsFS")
		_, err = e.stat(file)
		require.NoError(t, err)
		time.Sleep(200 * time.Millisecond) // it runs outside the request
		assert.EqualValues(t, 1, forgotten.Load(), "times that the kernel forgets the name")
		e.close(h)
	})
}

// The name of a file that a program reads goes away. The program goes on with its file.
func TestAHeldFileOutlivesItsName(t *testing.T) {
	for _, change := range []string{"saved over by another client and deleted here", "deleted by another client"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, false, func(e *nodeEnv, size int) {
				old := strings.Repeat("o", size)
				e.put("f", old)
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadOnly)
				require.NoError(t, err)
				if change == "deleted by another client" {
					require.NoError(t, e.ext.Remove(path.Join(e.dir, "f")))
				} else {
					e.put("f", strings.Repeat("s", size+1))
					_, err = e.stat(file)
					require.NoError(t, err)
					e.lookup("f")
					require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
				}
				held, err := e.stat(file)
				assert.NoError(t, err, "fstat of the open file")
				assert.EqualValues(t, size, held)
				same(t, old, e.read(h, size+1), "the program reads")
				assert.Error(t, e.write(h, "new"), "a write has no file to go to")
				e.close(h)
				_, err = e.root.Lookup(ctx, "f")
				assert.Equal(t, syscall.ENOENT, err, "the name")
				_, err = e.ext.Stat(path.Join(e.dir, "f"))
				assert.ErrorIs(t, err, os.ErrNotExist, "f on HopsFS")
			})
		})
	}
}

// A read that failed asks where the blocks are now, by the name the file has now.
func TestAReadIsRelocatedOnlyWithinItsFile(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		old, saved := strings.Repeat("o", size), strings.Repeat("s", size)
		e.put("f", old)
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(t, err)
		reader := file.fileProxy.(*RemoteROFileProxy)

		e.rename("f", "f.bak")
		e.put("f", saved)
		assert.True(t, reader.relocate(syscall.EIO), "by its new name")
		same(t, old, e.read(h, size), "after a rename the program reads")

		e.put("f.bak", saved)
		assert.False(t, reader.relocate(syscall.EIO), "the name is another file's")
		same(t, old, e.read(h, size), "after another client's save the program reads")
		e.close(h)
	})
}
