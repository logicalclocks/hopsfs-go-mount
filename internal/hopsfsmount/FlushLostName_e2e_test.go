// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Tests against a real HopsFS (NAMENODE_ADDRESS) of the close of a file whose name was deleted or
// given to another file while a program held it open with unsaved changes (HABLE-465). What HopsFS
// holds afterwards is read through a second client, which also plays the other pod.

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lostNameEnv struct {
	t     *testing.T
	mnt   string            // the mount point, which shows base
	base  string            // this test's directory on HopsFS
	other *HdfsAccessorImpl // another HopsFS client
}

func withLostNameEnv(t *testing.T, fn func(e *lostNameEnv)) {
	other := connectBackend(t).(*HdfsAccessorImpl)
	base := uniqueBackendBase("lostname")
	ensureBackendDir(t, other, base, base)
	withMount(t, base, false, func(mnt string, _ HdfsAccessor) {
		fn(&lostNameEnv{t: t, mnt: mnt, base: base, other: other})
	})
}

func (e *lostNameEnv) local(name string) string  { return filepath.Join(e.mnt, name) }
func (e *lostNameEnv) remote(name string) string { return path.Join(e.base, name) }

func (e *lostNameEnv) onHopsFS(name string) string {
	b, err := e.other.MetadataClient.ReadFile(e.remote(name))
	require.NoError(e.t, err)
	return string(b)
}

func (e *lostNameEnv) absentOnHopsFS(name string) {
	_, err := e.other.MetadataClient.Stat(e.remote(name))
	assert.ErrorIs(e.t, err, os.ErrNotExist)
}

func (e *lostNameEnv) otherClientWrites(name, content string) {
	w, err := e.other.MetadataClient.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = w.Write([]byte(content))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

// openChanged leaves name open with unsaved bytes. saved: HopsFS has an earlier version of it,
// otherwise it is a new file that no close has uploaded yet.
func (e *lostNameEnv) openChanged(name string, saved bool) *os.File {
	if saved {
		require.NoError(e.t, os.WriteFile(e.local(name), []byte("old"), 0644))
	}
	f, err := os.OpenFile(e.local(name), os.O_RDWR|os.O_CREATE, 0644)
	require.NoError(e.t, err)
	_, err = f.WriteString("OLD BYTES")
	require.NoError(e.t, err)
	return f
}

func (e *lostNameEnv) savesWork(name string) {
	for i := 0; i < 3; i++ {
		content := fmt.Sprintf("save %d", i)
		require.NoError(e.t, os.WriteFile(e.local(name), []byte(content), 0644), content)
		assert.Equal(e.t, content, e.onHopsFS(name))
	}
}

func savedAndNew(t *testing.T, fn func(e *lostNameEnv, saved bool)) {
	for _, saved := range []bool{true, false} {
		t.Run(fmt.Sprintf("saved=%v", saved), func(t *testing.T) {
			withLostNameEnv(t, func(e *lostNameEnv) { fn(e, saved) })
		})
	}
}

func TestCloseOfAFileDeletedThroughTheMountLeavesItDeleted(t *testing.T) {
	savedAndNew(t, func(e *lostNameEnv, saved bool) {
		t := e.t
		f := e.openChanged("f", saved)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		_, err := f.WriteString(" AND MORE")
		require.NoError(t, err, "the program goes on with its deleted file")

		assert.NoError(t, f.Close())
		e.absentOnHopsFS("f")
	})
}

func TestCloseOfAFileDeletedAndMadeAgainThroughTheMountLeavesTheNewFile(t *testing.T) {
	savedAndNew(t, func(e *lostNameEnv, saved bool) {
		t := e.t
		f := e.openChanged("f", saved)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		require.NoError(t, os.WriteFile(e.local("f"), []byte("new"), 0644))

		assert.NoError(t, f.Close())
		assert.Equal(t, "new", e.onHopsFS("f"))
		e.savesWork("f")
	})
}

// The ticket's sequence: an atomic save over a file that another program holds open and changed.
func TestCloseOfAFileReplacedByARenameThroughTheMountLeavesTheNewFile(t *testing.T) {
	savedAndNew(t, func(e *lostNameEnv, saved bool) {
		t := e.t
		f := e.openChanged("f", saved)
		defer f.Close()
		require.NoError(t, os.WriteFile(e.local("f.new"), []byte("new"), 0644))
		require.NoError(t, os.Rename(e.local("f.new"), e.local("f")))

		assert.NoError(t, f.Close())
		assert.Equal(t, "new", e.onHopsFS("f"))
		e.savesWork("f")
	})
}

func TestCloseOfAFileReplacedByAnotherClientFailsAndLeavesTheNewFile(t *testing.T) {
	withLostNameEnv(t, func(e *lostNameEnv) {
		f := e.openChanged("f", true)
		defer f.Close()
		e.otherClientWrites("f.new", "new")
		require.NoError(t, e.other.MetadataClient.Rename(e.remote("f.new"), e.remote("f")))

		assert.ErrorIs(t, f.Sync(), syscall.ESTALE)
		assert.ErrorIs(t, f.Close(), syscall.ESTALE)
		assert.Equal(t, "new", e.onHopsFS("f"))
	})
}

// Another mount saves a file by removing it and creating it again.
func TestCloseOfAFileSavedByAnotherClientFailsAndLeavesThatSave(t *testing.T) {
	withLostNameEnv(t, func(e *lostNameEnv) {
		f := e.openChanged("f", true)
		defer f.Close()
		require.NoError(t, e.other.MetadataClient.Remove(e.remote("f")))
		e.otherClientWrites("f", "new")

		assert.ErrorIs(t, f.Close(), syscall.ESTALE)
		assert.Equal(t, "new", e.onHopsFS("f"))
	})
}

func TestCloseOfAFileDeletedByAnotherClientFailsAndLeavesItDeleted(t *testing.T) {
	withLostNameEnv(t, func(e *lostNameEnv) {
		f := e.openChanged("f", true)
		defer f.Close()
		require.NoError(t, e.other.MetadataClient.Remove(e.remote("f")))

		assert.ErrorIs(t, f.Close(), syscall.ESTALE)
		e.absentOnHopsFS("f")
	})
}

func TestCloseOfAFileWhoseNameIsUnchangedUploads(t *testing.T) {
	savedAndNew(t, func(e *lostNameEnv, saved bool) {
		t := e.t
		f := e.openChanged("f", saved)
		defer f.Close()

		assert.NoError(t, f.Close())
		assert.Equal(t, "OLD BYTES", e.onHopsFS("f"))
		e.savesWork("f")
	})
}

func TestCloseOfARenamedFileUploadsUnderItsNewName(t *testing.T) {
	withLostNameEnv(t, func(e *lostNameEnv) {
		f := e.openChanged("f", true)
		defer f.Close()
		require.NoError(t, os.Rename(e.local("f"), e.local("g")))

		assert.NoError(t, f.Close())
		assert.Equal(t, "OLD BYTES", e.onHopsFS("g"))
		e.absentOnHopsFS("f")
	})
}
