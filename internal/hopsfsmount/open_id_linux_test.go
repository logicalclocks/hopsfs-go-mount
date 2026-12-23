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
	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hookedAccessor runs beforeOpen once, right before the next open on HopsFS: the mount has
// already chosen the path. It runs afterRename once, when HopsFS has made a rename and the mount
// does not know it yet.
type hookedAccessor struct {
	HdfsAccessor
	beforeOpen, afterRename atomic.Pointer[func()]
}

func (h *hookedAccessor) Rename2(oldPath, newPath string, options hdfs.RenameOptions) error {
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
	return h.HdfsAccessor.OpenRead(p)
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
			fs, err := NewFileSystem([]HdfsAccessor{acc}, dir, []string{"*"}, false, false, NewDefaultRetryPolicy(WallClock{}), WallClock{})
			require.NoError(t, err)
			root, err := fs.Root()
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
			var a fuse.Attr
			file.InvalidateMetadataCache()
			require.NoError(t, file.Attr(ctx, &a))
			return a.Size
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
