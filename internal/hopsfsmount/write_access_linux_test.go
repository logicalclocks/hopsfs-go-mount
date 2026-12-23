// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of writes the user may not make, against a real HopsFS (NAMENODE_ADDRESS,
// HOPSFS_TEST_DIR). Results are read back through a second client.

import (
	"os"
	"path"
	"strconv"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openAndWrite(p string, flags int, content string) error {
	f, err := os.OpenFile(p, flags, 0644)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(content); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func TestAWriteWithoutPermissionIsRefusedAtTheOpen(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		refused := func(what string, err error) { assert.ErrorIs(t, err, syscall.EACCES, what) }
		ways := func(name string) {
			refused("overwrite "+name, openAndWrite(e.local(name), os.O_WRONLY|os.O_TRUNC, "new"))
			refused("append to "+name, openAndWrite(e.local(name), os.O_WRONLY|os.O_APPEND, "new"))
			refused("read and write "+name, openAndWrite(e.local(name), os.O_RDWR, "new"))
			refused("truncate "+name, os.Truncate(e.local(name), 0))
		}
		e.writeLocal("own.txt", "original")
		require.NoError(t, os.Chmod(e.local("own.txt"), 0444)) // the pass of the write before ends here
		ways("own.txt")

		require.NoError(t, os.Mkdir(e.local("folder"), 0755))
		e.writeLocal("folder/in.txt", "original")
		require.NoError(t, os.Chmod(e.local("folder"), 0555))
		ways("folder/in.txt")
		assert.ErrorIs(t, openAndWrite(e.local("folder/new.txt"), os.O_WRONLY|os.O_CREATE, "new"), os.ErrPermission)

		assert.Equal(t, "original", e.readRemote("own.txt"))
		assert.Equal(t, "original", e.readRemote("folder/in.txt"))
		infos, err := e.ext.ReadDir(e.remote("folder"))
		require.NoError(t, err)
		assert.Len(t, infos, 1)

		require.NoError(t, os.Chmod(e.local("folder"), 0755))
		require.NoError(t, os.Chmod(e.local("own.txt"), 0644))
		for _, name := range []string{"own.txt", "folder/in.txt", "folder/new.txt"} {
			e.writeLocal(name, "allowed again")
			assert.Equal(t, "allowed again", e.readRemote(name))
		}
	})
}

// A mode counts at the open: the handle that made a file, or had it before a chmod, goes on writing.
func TestAHandleWritesOnAfterItsFileBecameReadOnly(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		f, err := os.OpenFile(e.local("made.txt"), os.O_CREATE|os.O_WRONLY, 0444)
		require.NoError(t, err)
		_, err = f.WriteString("made")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		e.writeLocal("held.txt", "one")
		f, err = os.OpenFile(e.local("held.txt"), os.O_WRONLY|os.O_APPEND, 0)
		require.NoError(t, err)
		require.NoError(t, os.Chmod(e.local("held.txt"), 0444))
		_, err = f.WriteString(" two")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		assert.Equal(t, "made", e.readRemote("made.txt"))
		assert.Equal(t, "one two", e.readRemote("held.txt"))
	})
}

func TestOpensForWritingInAFolderShareOneAccessCheck(t *testing.T) {
	setForTest(t, &CacheAttrsTimeDuration, 10*time.Minute)
	withNodes(t, false, func(e *nodeEnv, size int) {
		asked := map[string]int{}
		hook := func(p string, answered bool) {
			if answered {
				asked[p]++
			}
		}
		e.onCheck(&hook)
		for i := 0; i < 5; i++ {
			name := strconv.Itoa(i)
			e.put(name, "x")
			for j := 0; j < 2; j++ {
				h, err := e.open(e.lookup(name), fuse.OpenWriteOnly)
				require.NoError(t, err)
				e.close(h)
			}
			assert.Equal(t, 1, asked[path.Join(e.dir, name)], name)
		}
		assert.Equal(t, 1, asked[e.dir], "the folder")
	})
}

// secondConnector lets the mount change HopsFS while the first one waits in an access check.
func (e *nodeEnv) secondConnector() {
	tls, err := testTLSEnabled()
	require.NoError(e.t, err)
	acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tls, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(e.t, err)
	require.NoError(e.t, acc.EnsureConnected())
	e.root.FileSystem.HdfsAccessors = append(e.root.FileSystem.HdfsAccessors, &hookedAccessor{HdfsAccessor: acc})
}

func (e *nodeEnv) onCheck(hook *func(p string, answered bool)) {
	for _, acc := range e.root.FileSystem.HdfsAccessors {
		acc.(*hookedAccessor).onCheck.Store(hook)
	}
}

// A chmod while HopsFS answers the check of an open: the answer from before it is not kept.
func TestAChmodEndsAnAccessCheckThatRuns(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", "x")
		file := e.lookup("f")
		e.secondConnector()
		chmod := make(chan error, 1)
		hook := func(p string, answered bool) {
			if p != e.dir || !answered {
				return
			}
			e.onCheck(nil)
			go func() {
				req := &fuse.SetattrRequest{Valid: fuse.SetattrMode, Mode: os.ModeDir | 0555}
				chmod <- e.root.Setattr(ctx, req, &fuse.SetattrResponse{})
			}()
			time.Sleep(time.Second) // HopsFS has the new mode, and the chmod still waits to end the pass
		}
		e.onCheck(&hook)
		h, err := e.open(file, fuse.OpenWriteOnly)
		require.NoError(t, err)
		require.NoError(t, h.Release(ctx, &fuse.ReleaseRequest{}))
		require.NoError(t, <-chmod)
		_, err = e.open(file, fuse.OpenWriteOnly)
		assert.Equal(t, syscall.EACCES, err)
		require.NoError(t, e.ext.Chmod(e.dir, 0755))
	})
}

// The file goes while HopsFS is asked: the kernel has to look the name up again, not to fail the open.
func TestAnOpenOfAFileDeletedDuringItsCheckIsLookedUpAgain(t *testing.T) {
	withNodes(t, false, func(e *nodeEnv, size int) {
		e.put("f", "x")
		file := e.lookup("f")
		e.secondConnector()
		hook := func(p string, answered bool) {
			if p == path.Join(e.dir, "f") && !answered {
				e.onCheck(nil)
				assert.NoError(t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
			}
		}
		e.onCheck(&hook)
		_, err := e.open(file, fuse.OpenWriteOnly)
		assert.Equal(t, syscall.ESTALE, err)
	})
}
