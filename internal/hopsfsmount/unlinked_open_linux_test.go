// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that is deleted, or replaced by a rename, while a program holds it
// open, against a real HopsFS (NAMENODE_ADDRESS). Results are read back through a second client.

import (
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type openEnv struct {
	t   *testing.T
	mnt string       // this test's directory in the mount
	dir string       // the same on HopsFS
	ext *hdfs.Client // another HopsFS client
}

func (e *openEnv) local(name string) string  { return path.Join(e.mnt, name) }
func (e *openEnv) remote(name string) string { return path.Join(e.dir, name) }

func (e *openEnv) readRemote(name string) string {
	b, err := e.ext.ReadFile(e.remote(name))
	require.NoError(e.t, err)
	return string(b)
}

func (e *openEnv) writeLocal(name, content string) {
	require.NoError(e.t, os.WriteFile(e.local(name), []byte(content), 0644))
}

func withOpenEnv(t *testing.T, fn func(t *testing.T, e *openEnv)) {
	// HOPSFS_TEST_DIR: a HopsFS directory the test user may write, when that is not the root.
	base := "/" + strings.Trim(os.Getenv("HOPSFS_TEST_DIR"), "/")
	require.NoError(t, InitConnectionUser())
	tlsEnabled, err := testTLSEnabled()
	require.NoError(t, err)
	acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(t, err)
	require.NoError(t, acc.EnsureConnected())
	ext := acc.(*HdfsAccessorImpl).MetadataClient
	dir := path.Join(base, fmt.Sprintf("unlinked-%d", time.Now().UnixNano()))
	require.NoError(t, ext.Mkdir(dir, 0755))
	t.Cleanup(func() { ext.RemoveAll(dir) })
	withMount(t, base, false, func(mnt string, _ HdfsAccessor) {
		fn(t, &openEnv{t: t, mnt: path.Join(mnt, path.Base(dir)), dir: dir, ext: ext})
	})
}

// openChanged opens name and changes it: a new file, or one HopsFS has. The caller closes it in any
// case, before the unmount, which waits for it.
func (e *openEnv) openChanged(name string, onHopsFS bool) *os.File {
	if onHopsFS {
		e.writeLocal(name, "old")
	}
	f, err := os.OpenFile(e.local(name), os.O_RDWR|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	_, err = f.WriteString("OLD BYTES")
	require.NoError(e.t, err)
	return f
}

// onHopsFS is what the second client reads in the test's directory.
func (e *openEnv) onHopsFS() map[string]string {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	out := map[string]string{}
	for _, fi := range infos {
		out[fi.Name()] = e.readRemote(fi.Name())
	}
	return out
}

func newAndLanded(t *testing.T, fn func(t *testing.T, e *openEnv, onHopsFS bool)) {
	for _, onHopsFS := range []bool{false, true} {
		t.Run(fmt.Sprintf("onHopsFS=%v", onHopsFS), func(t *testing.T) {
			withOpenEnv(t, func(t *testing.T, e *openEnv) { fn(t, e, onHopsFS) })
		})
	}
}

func TestAFileDeletedWhileOpenStaysDeleted(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *openEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		// The program goes on with its file, as with a temporary file it deleted after the open.
		_, err := f.WriteString(" AND MORE")
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		_, err = f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "OLD BYTES AND MORE", string(b))
		require.NoError(t, f.Close())
		assert.Empty(t, e.onHopsFS())
		_, err = os.Stat(e.local("f"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestAFileMadeAgainWhileTheOldOneIsOpenKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *openEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		e.writeLocal("f", "new")
		require.NoError(t, f.Chmod(0600)) // of the deleted file, not of the new one
		require.NoError(t, f.Close())
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		fi, err := e.ext.Stat(e.remote("f"))
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0644), fi.Mode().Perm())
		e.savesTenTimes("f")
	})
}

func (e *openEnv) savesTenTimes(name string) {
	for i := 0; i < 10; i++ {
		require.NoError(e.t, os.WriteFile(e.local(name), []byte(fmt.Sprintf("save %d", i)), 0644), "save %d", i)
	}
	assert.Equal(e.t, map[string]string{name: "save 9"}, e.onHopsFS())
}

func TestAnAtomicSaveOverAnOpenFileKeepsItsBytes(t *testing.T) {
	newAndLanded(t, func(t *testing.T, e *openEnv, onHopsFS bool) {
		f := e.openChanged("f", onHopsFS)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		require.NoError(t, f.Close())
		assert.Equal(t, map[string]string{"f": "new"}, e.onHopsFS())
		e.savesTenTimes("f")
	})
}

func TestAnAtomicSaveOverAFileOpenForReading(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		e.writeLocal("f", "old")
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		e.writeLocal("f.tmp", "new")
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
		b, err := io.ReadAll(f)
		require.NoError(t, err)
		assert.Equal(t, "old", string(b), "the reader keeps the file it opened")
		require.NoError(t, f.Close())
		assert.Equal(t, "new", e.readRemote("f"))
		e.savesTenTimes("f")
	})
}

func (e *openEnv) fileID(name string) uint64 {
	fi, err := e.ext.Stat(e.remote(name))
	require.NoError(e.t, err)
	return fi.(*hdfs.FileInfo).FileId()
}

// A keeps the deleted file open while B still writes the new one: A's close leaves B's file alone.
// HopsFS would complete B's file by its path, and B's close would have to make it once more.
func TestACloseOfADeletedFileLeavesTheNewOneOpen(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		a := e.openChanged("f", false)
		defer a.Close()
		require.NoError(t, os.Remove(e.local("f")))
		b := e.openChanged("f", false)
		defer b.Close()
		made := e.fileID("f")
		require.NoError(t, a.Close())
		require.NoError(t, b.Close())
		assert.Equal(t, map[string]string{"f": "OLD BYTES"}, e.onHopsFS())
		assert.Equal(t, made, e.fileID("f"), "the file B made, not made once more")
	})
}

// HopsFS refuses the delete, or the rename over it: the file is as before, and its close uploads it.
func TestARefusedChangeOfAnOpenFileLosesNothing(t *testing.T) {
	for _, onHopsFS := range []bool{false, true} {
		for _, rename := range []bool{false, true} {
			t.Run(fmt.Sprintf("onHopsFS=%v rename=%v", onHopsFS, rename), func(t *testing.T) {
				withOpenEnv(t, func(t *testing.T, e *openEnv) {
					refusedChange(t, e, onHopsFS, rename)
				})
			})
		}
	}
}

func refusedChange(t *testing.T, e *openEnv, onHopsFS, rename bool) {
	require.NoError(t, os.Mkdir(e.local("ro"), 0755))
	f := e.openChanged("ro/f", onHopsFS)
	defer f.Close()
	e.writeLocal("other", "new")
	require.NoError(t, e.ext.Chmod(e.remote("ro"), 0555))
	defer e.ext.Chmod(e.remote("ro"), 0755)
	if rename {
		require.Error(t, os.Rename(e.local("other"), e.local("ro/f")))
	} else {
		require.Error(t, os.Remove(e.local("ro/f")))
	}
	if onHopsFS { // its close makes the file again, which the folder has to allow
		require.NoError(t, e.ext.Chmod(e.remote("ro"), 0755))
	}
	require.NoError(t, f.Close())
	assert.Equal(t, "OLD BYTES", e.readRemote("ro/f"))
}
