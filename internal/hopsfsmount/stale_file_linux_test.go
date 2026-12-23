// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a file that another client writes again, on a mount with the page cache on,
// against a real HopsFS (NAMENODE_ADDRESS).

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type staleEnv struct {
	t   *testing.T
	mnt string       // this test's directory in the mount
	dir string       // the same on HopsFS
	ext *hdfs.Client // another HopsFS client
}

func (e *staleEnv) local(name string) string  { return path.Join(e.mnt, name) }
func (e *staleEnv) remote(name string) string { return path.Join(e.dir, name) }

func (e *staleEnv) readRemote(name string) string {
	b, err := e.ext.ReadFile(e.remote(name))
	require.NoError(e.t, err)
	return string(b)
}

func (e *staleEnv) writeLocal(name, content string) {
	require.NoError(e.t, os.WriteFile(e.local(name), []byte(content), 0644))
}

func withStaleEnv(t *testing.T, fn func(t *testing.T, e *staleEnv)) {
	// HOPSFS_TEST_DIR: a HopsFS directory the test user may write, when that is not the root.
	base := "/" + strings.Trim(os.Getenv("HOPSFS_TEST_DIR"), "/")
	require.NoError(t, InitConnectionUser())
	tlsEnabled, err := testTLSEnabled()
	require.NoError(t, err)
	acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(t, err)
	require.NoError(t, acc.EnsureConnected())
	ext := acc.(*HdfsAccessorImpl).MetadataClient
	dir := path.Join(base, fmt.Sprintf("stale-%d", time.Now().UnixNano()))
	require.NoError(t, ext.Mkdir(dir, 0755))
	t.Cleanup(func() { ext.RemoveAll(dir) })
	withMount(t, base, false, func(mnt string, _ HdfsAccessor) {
		fn(t, &staleEnv{t: t, mnt: path.Join(mnt, path.Base(dir)), dir: dir, ext: ext})
	})
}

func withPageCache(t *testing.T, fn func(t *testing.T, e *staleEnv)) {
	setForTest(t, &EnablePageCache, true)
	setForTest(t, &StagingCache, newTestCache(t, 100))
	withStaleEnv(t, fn)
}

// withPageCacheOnly has no staging cache, so an open reads straight from HopsFS, as for a file above 1 MB.
func withPageCacheOnly(t *testing.T, fn func(t *testing.T, e *staleEnv)) {
	setForTest(t, &EnablePageCache, true)
	setForTest(t, &StagingCache, nil)
	withStaleEnv(t, fn)
}

// saveRemote is another client's save: a new file under the name.
func (e *staleEnv) saveRemote(name, content string) {
	if err := e.ext.Remove(e.remote(name)); err != nil {
		require.ErrorIs(e.t, err, os.ErrNotExist)
	}
	w, err := e.ext.Create(e.remote(name))
	require.NoError(e.t, err)
	_, err = w.Write([]byte(content))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

// readOnly opens and reads, with no fstat between the two that has the kernel ask for the size.
func (e *staleEnv) readOnly(name string) string {
	fd, err := syscall.Open(e.local(name), syscall.O_RDONLY, 0)
	require.NoError(e.t, err)
	defer syscall.Close(fd)
	var out bytes.Buffer
	b := make([]byte, 1<<16)
	for {
		n, err := syscall.Read(fd, b)
		require.NoError(e.t, err)
		if n == 0 {
			return out.String()
		}
		out.Write(b[:n])
	}
}

func TestAnOpenSeesWhatAnotherClientSaved(t *testing.T) {
	for name, with := range map[string]func(*testing.T, func(*testing.T, *staleEnv)){"stagingCache": withPageCache, "remote": withPageCacheOnly} {
		t.Run(name, func(t *testing.T) {
			with(t, func(t *testing.T, e *staleEnv) {
				for i, size := range []int{100, 9000, 9000, 50, 70000} {
					want := strings.Repeat(string(rune('a'+i)), size)
					e.saveRemote("f", want)
					if got := e.readOnly("f"); got != want {
						t.Errorf("save %d of %d bytes: read %d bytes that start with %.1q", i, size, len(got), got)
					}
				}
			})
		})
	}
}

func TestAppendsOfTwoClientsBothStay(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		want := "row 0\n"
		e.saveRemote("log", want)
		require.Equal(t, want, e.readOnly("log"))
		for i := 1; i < 5; i += 2 {
			want += fmt.Sprintf("row %d\n", i)
			e.saveRemote("log", want)
			f, err := os.OpenFile(e.local("log"), os.O_APPEND|os.O_WRONLY, 0)
			require.NoError(t, err)
			row := fmt.Sprintf("row %d\n", i+1)
			_, err = f.WriteString(row)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			want += row
			require.Equal(t, want, e.readRemote("log"))
		}
	})
}

// A program appends after another client made the file longer, and reads back through the same handle.
func TestAnAppendIsReadBackWhereItIs(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		e.saveRemote("f", strings.Repeat("o", 10))
		e.readOnly("f")
		theirs, mine := strings.Repeat("s", 20010), strings.Repeat("n", 65536)
		e.saveRemote("f", theirs)
		fd, err := syscall.Open(e.local("f"), syscall.O_RDWR|syscall.O_APPEND, 0)
		require.NoError(t, err)
		defer syscall.Close(fd)
		_, err = syscall.Write(fd, []byte(mine))
		require.NoError(t, err)
		b := make([]byte, 200000)
		require.Eventually(t, func() bool {
			n := 0
			for {
				m, err := syscall.Pread(fd, b[n:], int64(n))
				require.NoError(t, err)
				if m == 0 {
					return string(b[:n]) == theirs+mine
				}
				n += m
			}
		}, 2*time.Second, 5*time.Millisecond)
	})
}

// A program takes O_APPEND off its handle, and writes where it seeks to.
func TestAWriteAfterTheAppendFlagIsTakenOff(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		e.saveRemote("f", "0123456789")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR|os.O_APPEND, 0)
		require.NoError(t, err)
		_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETFL, 0)
		require.Zero(t, errno)
		_, err = syscall.Seek(int(f.Fd()), 0, io.SeekStart)
		require.NoError(t, err)
		_, err = syscall.Write(int(f.Fd()), []byte("HEAD"))
		require.NoError(t, err)
		require.NoError(t, f.Close())
		assert.Equal(t, "HEAD456789", e.readRemote("f"))
	})
}

// A program holds a file open while another client saves it at the same size, and the folder is listed.
// The copy the program read is the old version, so no later open may take it for the new one.
func TestAListingDoesNotMakeAnOldCopyTheNewVersion(t *testing.T) {
	for _, listing := range []string{"none", "ls", "ls -l"} {
		t.Run(listing, func(t *testing.T) {
			withPageCache(t, func(t *testing.T, e *staleEnv) {
				theirs := strings.Repeat("s", 4096)
				e.saveRemote("f", strings.Repeat("o", 4096))
				f, err := os.Open(e.local("f"))
				require.NoError(t, err)
				defer f.Close()
				_, err = io.Copy(io.Discard, f)
				require.NoError(t, err)
				e.saveRemote("f", theirs)
				if listing != "none" {
					_, err = os.ReadDir(e.mnt)
					require.NoError(t, err)
				}
				if listing == "ls -l" {
					_, err = os.Stat(e.local("f"))
					require.NoError(t, err)
				}
				require.NoError(t, f.Close())
				require.Eventually(t, func() bool { return StagingCache.Contains(e.remote("f")) }, 5*time.Second, 5*time.Millisecond)

				assert.Equal(t, theirs, e.readOnly("f"))
				a, err := os.OpenFile(e.local("f"), os.O_APPEND|os.O_WRONLY, 0)
				require.NoError(t, err)
				_, err = a.WriteString("ROW")
				require.NoError(t, err)
				require.NoError(t, a.Close())
				assert.Equal(t, theirs+"ROW", e.readRemote("f"))
			})
		})
	}
}

// HopsFS refuses the upload of a changed file and keeps the old one: a later open reads what HopsFS has.
func TestBytesThatHopsFSRefusedAreNotReadAgain(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		e.saveRemote("f", "old!")
		f, err := os.OpenFile(e.local("f"), os.O_RDWR, 0)
		require.NoError(t, err)
		defer f.Close()
		require.NoError(t, e.ext.Chmod(e.remote("f"), 0444))
		require.NoError(t, e.ext.Chmod(e.dir, 0555))
		defer e.ext.Chmod(e.dir, 0755)
		_, err = f.WriteString("NEW!")
		require.NoError(t, err)
		require.Error(t, f.Close())
		require.Equal(t, "old!", e.readRemote("f"))
		assert.Eventually(t, func() bool { return e.readOnly("f") == "old!" }, 5*time.Second, 50*time.Millisecond)

		// A program that only reads has nothing to upload at its close, whatever was refused before it.
		require.NoError(t, e.ext.Chmod(e.dir, 0755))
		r, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer r.Close()
		_, err = io.Copy(io.Discard, r)
		require.NoError(t, err)
		e.saveRemote("f", "saved by another client")
		require.NoError(t, r.Close())
		assert.Equal(t, "saved by another client", e.readRemote("f"))
	})
}

// A program that saves a state file twice within a second reads the second version, though both have
// one size, one path and one mtime in whole seconds.
func TestAFolderSwappedWithinASecondIsReadAnew(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		for i := 0; i < 12; i++ {
			want := fmt.Sprintf("version %02d", i)
			require.NoError(t, os.Mkdir(e.local("m.tmp"), 0755))
			e.writeLocal("m.tmp/state", want)
			if i > 0 {
				require.NoError(t, os.Rename(e.local("m"), e.local("m.old")))
			}
			require.NoError(t, os.Rename(e.local("m.tmp"), e.local("m")))
			require.NoError(t, os.RemoveAll(e.local("m.old")))
			assert.Equal(t, want, e.readOnly("m/state"))
		}
	})
}

func TestAReadKeepsTheTimeOfTheFile(t *testing.T) {
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		e.saveRemote("f", "content")
		before, err := os.Stat(e.local("f"))
		require.NoError(t, err)
		time.Sleep(1100 * time.Millisecond)
		f, err := os.Open(e.local("f"))
		require.NoError(t, err)
		defer f.Close()
		_, err = io.Copy(io.Discard, f)
		require.NoError(t, err)
		time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond) // the kernel asks again
		during, err := f.Stat()
		require.NoError(t, err)
		assert.Equal(t, before.ModTime(), during.ModTime())
	})
}

func TestATimeThatAProgramSetsIsKept(t *testing.T) {
	want := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	mtimeOf := func(e *staleEnv, name string) time.Time {
		fi, err := e.ext.Stat(e.remote(name))
		require.NoError(e.t, err)
		return fi.ModTime().UTC()
	}
	withPageCache(t, func(t *testing.T, e *staleEnv) {
		e.writeLocal("closed", "x")
		require.NoError(t, os.Chtimes(e.local("closed"), want, want))
		assert.Equal(t, want, mtimeOf(e, "closed"))

		for name, content := range map[string]string{"open": "x", "empty": ""} { // as tar and cp -p do it, before the close
			f, err := os.Create(e.local(name))
			require.NoError(t, err)
			_, err = f.WriteString(content)
			require.NoError(t, err)
			require.NoError(t, os.Chtimes(e.local(name), want, want))
			require.NoError(t, f.Close())
			assert.Equal(t, want, mtimeOf(e, name), name)
		}

		e.writeLocal("again", "x")
		require.NoError(t, os.Chtimes(e.local("again"), want, want))
		e.writeLocal("again", "y")
		assert.WithinDuration(t, time.Now(), mtimeOf(e, "again"), time.Minute, "a write after it has its own time")

		require.NoError(t, os.Mkdir(e.local("dir"), 0755))
		require.NoError(t, os.Chtimes(e.local("dir"), want, want))
		assert.Equal(t, want, mtimeOf(e, "dir"))
	})
}
