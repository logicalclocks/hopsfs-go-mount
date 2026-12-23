// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// A file's name goes to another file before its close, against a real HopsFS (NAMENODE_ADDRESS,
// HOPSFS_TEST_DIR).

import (
	"fmt"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"bazil.org/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// uploadHooks runs its hook once, right before the last call of the mount's next upload reaches HopsFS.
type uploadHooks struct {
	HdfsAccessor
	beforeComplete atomic.Pointer[func()]
}

func runOnce(hook *atomic.Pointer[func()]) {
	if h := hook.Swap(nil); h != nil {
		(*h)()
	}
}

func (u *uploadHooks) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	w, err := u.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	if err != nil {
		return nil, err
	}
	return &hookedWriter{HdfsWriter: w, hooks: u}, nil
}

type hookedWriter struct {
	HdfsWriter
	hooks *uploadHooks
}

func (w *hookedWriter) Close() error {
	runOnce(&w.hooks.beforeComplete)
	return w.HdfsWriter.Close()
}

func (e *nodeEnv) uploadHooks() *uploadHooks {
	u := &uploadHooks{HdfsAccessor: e.acc.HdfsAccessor}
	e.acc.HdfsAccessor = u
	return u
}

func (e *nodeEnv) create(name string) *FileHandle {
	_, h, err := e.root.Create(ctx, &fuse.CreateRequest{Name: name, Flags: fuse.OpenReadWrite | fuse.OpenCreate, Mode: 0644}, &fuse.CreateResponse{})
	require.NoError(e.t, err)
	return h.(*FileHandle)
}

// A program makes a log and keeps it open. The log is rotated, and the next one is made and kept open
// too. The close of the first log ends the first one, not the file that has its old name now.
func TestTheCloseOfARotatedLogKeepsBothLogs(t *testing.T) {
	for _, size := range []int{4096, 200 * 1024} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			withPageCache(t, func(t *testing.T, e *openEnv) {
				first, second := strings.Repeat("1", size), strings.Repeat("2", size)
				newLog := func(content string) *os.File {
					f, err := os.OpenFile(e.local("log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
					require.NoError(t, err)
					_, err = f.WriteString(content)
					require.NoError(t, err)
					return f
				}
				a := newLog(first)
				defer a.Close()
				require.NoError(t, os.Rename(e.local("log"), e.local("log.1")))
				b := newLog(second)
				defer b.Close()
				require.NoError(t, a.Close())
				same(t, first, e.readRemote("log.1"), "log.1 on HopsFS after its close")
				require.NoError(t, b.Close())
				same(t, first, e.readRemote("log.1"), "log.1 on HopsFS")
				same(t, second, e.readRemote("log"), "log on HopsFS")
			})
		})
	}
}

// The last call of a close reaches HopsFS after the file was deleted and another one was made there.
func TestALateCloseDoesNotFillTheNextFile(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		hooks := e.uploadHooks()
		h := e.create("f")
		require.NoError(t, e.write(h, strings.Repeat("o", size)))
		var next *FileHandle
		hook := func() { // the delete waits for the close first, and then goes on
			require.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
			next = e.create("f")
		}
		hooks.beforeComplete.Store(&hook)
		assert.NoError(t, h.Flush(ctx, &fuse.FlushRequest{}), "the close of a deleted file")
		require.NoError(t, h.Release(ctx, &fuse.ReleaseRequest{}))
		fi, err := e.ext.Stat(path.Join(e.dir, "f"))
		require.NoError(t, err)
		assert.Zero(t, fi.Size(), "the next file, which nobody has written yet")
		e.close(next)
		assert.Empty(t, e.onHopsFS("f"))
	})
}
