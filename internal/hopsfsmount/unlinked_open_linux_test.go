// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that is deleted, or replaced by a rename, while a program holds it
// open, against a real HopsFS (NAMENODE_ADDRESS). Results are read back through a second client.

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"strings"
	"sync"
	"syscall"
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

// writeRemote makes the file through the other client, so this mount has no copy of it.
func (e *openEnv) writeRemote(name, content string) {
	w, err := e.ext.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = io.WriteString(w, content)
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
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

// A file with no staging copy, since it is large or the node's disk is full, is read from HopsFS
// until its first write. Before the first use its name may go to another file. With the page cache
// on, as in a pod, the kernel sends a write only at the close. The program goes on with the file it
// opened, as on a local disk.
func withoutStagingCopies(t *testing.T, pageCache bool, fn func(t *testing.T, e *openEnv)) {
	limit, enabled := StagingCacheMaxFileSize, EnablePageCache
	StagingCacheMaxFileSize, EnablePageCache = 1, pageCache
	t.Cleanup(func() { StagingCacheMaxFileSize, EnablePageCache = limit, enabled })
	withOpenEnv(t, fn)
}

// withStagingCopies runs fn with the default limits: a file up to 1 MB gets a local copy at its open.
func withStagingCopies(t *testing.T, pageCache bool, fn func(t *testing.T, e *openEnv)) {
	enabled := EnablePageCache
	EnablePageCache = pageCache
	t.Cleanup(func() { EnablePageCache = enabled })
	withOpenEnv(t, fn)
}

const inBlocks = 100 * 1024 // more than HopsFS stores in its database

// Another client saves over the file while the program has it open. The program's change has no
// file to go to: it gets an error, and the other client's file stays as it is.
func TestAFirstWriteAfterAnotherClientsSave(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			t.Run(fmt.Sprintf("pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withoutStagingCopies(t, pageCache, func(t *testing.T, e *openEnv) {
					saved := strings.Repeat("s", size+1)
					e.writeRemote("f", strings.Repeat("o", size))
					f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
					require.NoError(t, err)
					defer f.Close()
					e.writeRemote("g", saved)
					require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
					_, err = f.WriteAt([]byte(strings.Repeat("n", 4096)), 0)
					if err == nil && pageCache { // the kernel sends it now
						err = f.Sync()
					}
					assert.Error(t, err)
					f.Close()
					assert.True(t, saved == e.readRemote("f"), "the other client's file")
				})
			})
		}
	}
}

// Another client changes the file after the kernel asked for its size. A program that opens it then
// and reads as many bytes as fstat gives, as Node's readFileSync does, gets the whole file.
func TestAnOpenTellsTheNewSize(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			for _, change := range []string{"longer", "shorter", "appended"} {
				told := func(t *testing.T, e *openEnv) { openTellsTheSize(t, e, change, size) }
				t.Run(fmt.Sprintf("%s pageCache=%v size=%d", change, pageCache, size), func(t *testing.T) {
					withoutStagingCopies(t, pageCache, told)
				})
				t.Run(fmt.Sprintf("%s staging copies pageCache=%v size=%d", change, pageCache, size), func(t *testing.T) {
					withStagingCopies(t, pageCache, told)
				})
			}
		}
	}
}

func openTellsTheSize(t *testing.T, e *openEnv, change string, size int) {
	old := strings.Repeat("o", size)
	e.writeRemote("f", old)
	fi, err := os.Stat(e.local("f"))
	require.NoError(t, err)
	require.EqualValues(t, size, fi.Size())
	want := strings.Repeat("s", 2*size)
	switch change {
	case "appended":
		want = old + want
		w, err := e.ext.Append(e.remote("f"))
		require.NoError(t, err)
		_, err = io.WriteString(w, want[size:])
		require.NoError(t, err)
		require.NoError(t, w.Close())
	case "shorter":
		want = want[:size/2]
		fallthrough
	default:
		e.writeRemote("g", want)
		require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
	}
	f, err := os.Open(e.local("f"))
	require.NoError(t, err)
	defer f.Close()
	fi, err = f.Stat()
	require.NoError(t, err)
	assert.EqualValues(t, len(want), fi.Size(), "fstat after the open")
	b := make([]byte, fi.Size())
	n, err := io.ReadFull(f, b)
	assert.NoError(t, err)
	assert.True(t, want == string(b[:n]), "the program reads %d of %d bytes, first %.8q", n, len(want), b[:n])
	rest, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Empty(t, rest, "bytes behind the size")
}

// Another client saves over a file that a program reads. The program goes on with the whole file that it
// opened, also once the kernel asked for the size again. The mount notices the new file then. The first
// stat or open by name can still get the old one, and those after it get the new one, though the program
// still holds the old one.
func TestAHeldFileKeepsItsSize(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, change := range []string{"longer", "shorter"} {
			for _, look := range []string{"fstat", "ls -l"} {
				t.Run(fmt.Sprintf("%s %s pageCache=%v", change, look, pageCache), func(t *testing.T) {
					setForTest(t, &CacheAttrsTimeDuration, 200*time.Millisecond)
					withoutStagingCopies(t, pageCache, func(t *testing.T, e *openEnv) { heldFile(t, e, change, look) })
				})
			}
		}
	}
}

func heldFile(t *testing.T, e *openEnv, change, look string) {
	want, saved := strings.Repeat("o", inBlocks), strings.Repeat("s", 2*inBlocks)
	if change == "shorter" {
		saved = saved[:inBlocks/2]
	}
	e.writeRemote("f", want)
	f, err := os.Open(e.local("f"))
	require.NoError(t, err)
	defer f.Close()
	e.writeRemote("g", saved)
	require.NoError(t, e.ext.Rename(e.remote("g"), e.remote("f")))
	time.Sleep(2 * CacheAttrsTimeDuration)
	if look == "ls -l" {
		require.NoError(t, exec.Command("ls", "-l", e.mnt).Run())
	}
	fi, err := f.Stat()
	require.NoError(t, err)
	assert.EqualValues(t, len(want), fi.Size(), "fstat of the open file")
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.True(t, want == string(b), "the program reads %d bytes of its %d, first %.8q", len(b), len(want), b)
	require.Eventually(t, func() bool {
		fi, err := os.Stat(e.local("f"))
		return err == nil && fi.Size() == int64(len(saved))
	}, 5*time.Second, 20*time.Millisecond, "stat of the name")
	b, err = os.ReadFile(e.local("f"))
	require.NoError(t, err)
	assert.True(t, saved == string(b), "the next open reads %d bytes of %d, first %.8q", len(b), len(saved), b)
	_, err = f.Seek(0, io.SeekStart)
	require.NoError(t, err)
	b, err = io.ReadAll(f)
	require.NoError(t, err)
	assert.True(t, want == string(b), "the program reads its own file again: %d bytes, first %.8q", len(b), b)
}

// Another client deletes files that a program here reads. More than a minute later the kernel asks for the
// names again, and the first call by name finds them free.
func TestTheNameOfAHeldFileIsFreeAfterItsDelete(t *testing.T) {
	withoutStagingCopies(t, true, func(t *testing.T, e *openEnv) {
		names := []string{"write", "append", "mkdir", "stat", "read"}
		for _, name := range names {
			e.writeRemote(name, "old bytes")
			f, err := os.Open(e.local(name))
			require.NoError(t, err)
			defer f.Close()
			require.NoError(t, e.ext.Remove(e.remote(name)))
		}
		time.Sleep(63 * time.Second)
		e.writeLocal("write", "new")
		assert.Equal(t, "new", e.readRemote("write"))
		f, err := os.OpenFile(e.local("append"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
		require.NoError(t, err)
		_, err = f.WriteString("row")
		assert.NoError(t, err)
		require.NoError(t, f.Close())
		assert.Equal(t, "row", e.readRemote("append"))
		assert.NoError(t, os.Mkdir(e.local("mkdir"), 0755))
		_, err = os.Stat(e.local("stat"))
		assert.ErrorIs(t, err, os.ErrNotExist)
		_, err = os.ReadFile(e.local("read"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestAFirstUseAfterTheNameIsAnotherFiles(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, change := range []string{"deleted", "replaced", "renamed away", "folder renamed"} {
			for _, write := range []bool{false, true} {
				for _, size := range []int{4096, inBlocks} {
					t.Run(fmt.Sprintf("%s pageCache=%v write=%v size=%d", change, pageCache, write, size), func(t *testing.T) {
						withoutStagingCopies(t, pageCache, func(t *testing.T, e *openEnv) { firstUse(t, e, change, write, size) })
					})
				}
			}
		}
	}
}

// The datanodes drop the blocks of a deleted file some time after the delete.
func TestAFirstUseHalfAMinuteAfterTheDelete(t *testing.T) {
	withoutStagingCopies(t, true, func(t *testing.T, e *openEnv) {
		e.writeRemote("f", strings.Repeat("o", inBlocks))
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		require.NoError(t, os.Remove(e.local("f")))
		e.writeLocal("f", strings.Repeat("s", inBlocks))
		time.Sleep(30 * time.Second)
		start := time.Now()
		b, err := io.ReadAll(f)
		assert.Less(t, time.Since(start), deletedReadWait+5*time.Second)
		t.Logf("read %d bytes, first %.4q, error %v", len(b), b, err)
		assert.Zero(t, strings.Count(string(b), "s"), "bytes of the new file")
		assert.True(t, err != nil || len(b) == inBlocks, "a short read has an error")
	})
}

func firstUse(t *testing.T, e *openEnv, change string, write bool, size int) {
	want, saved := strings.Repeat("o", size), strings.Repeat("s", size+1)
	require.NoError(t, os.Mkdir(e.local("d"), 0755))
	e.writeRemote("d/f", want)
	f, err := os.OpenFile(e.local("d/f"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	second, err := os.Open(e.local("d/f")) // reads through the same reader
	require.NoError(t, err)
	defer second.Close()
	update := func() {
		_, err := f.WriteAt([]byte(strings.Repeat("n", 4096)), 0) // a whole page: the kernel reads nothing first
		require.NoError(t, err)
		want = strings.Repeat("n", 4096) + want[4096:]
	}
	if write && EnablePageCache {
		update()
	}
	left := map[string]string{"d/f": saved}
	switch change {
	case "deleted":
		require.NoError(t, os.Remove(e.local("d/f")))
		delete(left, "d/f")
	case "replaced":
		e.writeLocal("d/f.tmp", saved)
		require.NoError(t, os.Rename(e.local("d/f.tmp"), e.local("d/f")))
	case "renamed away":
		require.NoError(t, os.Rename(e.local("d/f"), e.local("d/f.bak")))
		e.writeLocal("d/f", saved)
	case "folder renamed":
		require.NoError(t, os.Rename(e.local("d"), e.local("away")))
		require.NoError(t, os.Mkdir(e.local("d"), 0755))
		e.writeLocal("d/f", saved)
	}
	if write && !EnablePageCache {
		update()
	}
	require.NoError(t, f.Sync())
	for _, h := range []*os.File{f, second} {
		b, err := io.ReadAll(h)
		require.NoError(t, err)
		assert.True(t, want == string(b), "the program reads %d bytes of its %d, first %.8q", len(b), size, b)
	}
	require.NoError(t, second.Close())
	require.NoError(t, f.Close())
	switch change {
	case "renamed away":
		left["d/f.bak"] = want
	case "folder renamed":
		left["away/f"] = want
	}
	for name, content := range left {
		assert.True(t, content == e.readRemote(name), "HopsFS holds the right bytes in %s", name)
	}
	if change == "deleted" {
		_, err := e.ext.Stat(e.remote("d/f"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	}
}

// Each version is one letter and has its own length. Every open reads one whole version.
func TestOpensDuringSaves(t *testing.T) {
	for _, pageCache := range []bool{false, true} {
		for _, size := range []int{4096, inBlocks} {
			saves := func(t *testing.T, e *openEnv) { opensDuringSaves(t, e, size) }
			t.Run(fmt.Sprintf("pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withoutStagingCopies(t, pageCache, saves)
			})
			t.Run(fmt.Sprintf("staging copies pageCache=%v size=%d", pageCache, size), func(t *testing.T) {
				withStagingCopies(t, pageCache, saves)
			})
		}
	}
}

func opensDuringSaves(t *testing.T, e *openEnv, smallest int) {
	size := func(v int) int { return smallest + v%7*1000 }
	save := func(v int) {
		e.writeLocal("f.tmp", strings.Repeat(string(rune('a'+v%7)), size(v)))
		require.NoError(t, os.Rename(e.local("f.tmp"), e.local("f")))
	}
	save(0)
	done := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 3; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for opens := 0; ; opens++ {
				select {
				case <-done:
					assert.Greater(t, opens, 10)
					return
				default:
				}
				b, err := os.ReadFile(e.local("f"))
				if !assert.NoError(t, err) || !assert.NotEmpty(t, b) {
					return
				}
				if v := int(b[0] - 'a'); !assert.Equal(t, size(v), len(b), "version %d", v) ||
					!assert.Equal(t, len(b), strings.Count(string(b), string(b[:1])), "one version") {
					return
				}
			}
		}()
	}
	for v := 1; v <= 20; v++ {
		save(v)
	}
	close(done)
	readers.Wait()
}

// The mount's own upload gives a file a new id: the next open is no other file.
func TestAnOpenAfterTheMountsOwnUploadKeepsTheNode(t *testing.T) {
	withoutStagingCopies(t, false, func(t *testing.T, e *openEnv) {
		e.writeLocal("f", strings.Repeat("a", inBlocks))
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("b"), 0)
		require.NoError(t, err)
		require.NoError(t, f.Close())
		// The kernel releases the handle after the close returned. Until then stat gives the id from
		// before the upload, since a program may not see the number of its open file change.
		var before os.FileInfo
		require.Eventually(t, func() bool {
			before, err = os.Stat(e.local("f"))
			return err == nil && before.Sys().(*syscall.Stat_t).Ino == e.fileID("f")
		}, 10*time.Second, 10*time.Millisecond)
		b, err := os.ReadFile(e.local("f"))
		require.NoError(t, err)
		assert.True(t, "b"+strings.Repeat("a", inBlocks-1) == string(b))
		after, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		assert.True(t, os.SameFile(before, after), "the open changed the file's inode")
	})
}
