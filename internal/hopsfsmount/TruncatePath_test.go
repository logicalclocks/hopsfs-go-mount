// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of a size change that names no open handle (truncate(2), and the truncate
// of an open with O_TRUNC), against a real HopsFS (NAMENODE_ADDRESS). They work in a directory
// of their own under HOPSFS_TEST_DIR, or under /tmp_e2e_vd, and read results back through a
// second client.

import (
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

type truncEnv struct {
	t   *testing.T
	mnt string       // mount point of dir
	dir string       // this test's HopsFS directory
	ext HdfsAccessor // another HopsFS client
}

func (e *truncEnv) local(name string) string  { return path.Join(e.mnt, name) }
func (e *truncEnv) remote(name string) string { return path.Join(e.dir, name) }

func withTruncEnv(t *testing.T, fn func(e *truncEnv)) {
	ext := connectBackend(t)
	dir := uniqueBackendBase("truncate")
	if base := strings.TrimSpace(os.Getenv("HOPSFS_TEST_DIR")); base != "" {
		dir = path.Join(base, uniqueTestName("truncate"))
		require.NoError(t, ext.Mkdir(dir, 0755))
		t.Cleanup(func() { removeBackendRecursive(ext, dir) })
	} else {
		ensureBackendDir(t, ext, dir, dir)
	}
	withMount(t, dir, false, func(mnt string, _ HdfsAccessor) {
		fn(&truncEnv{t: t, mnt: mnt, dir: dir, ext: ext})
	})
}

func (e *truncEnv) writeExternal(name, content string) {
	_ = e.ext.Remove(e.remote(name))
	w, err := e.ext.CreateFile(e.remote(name), 0644, false)
	require.NoError(e.t, err)
	_, err = w.Write([]byte(content))
	require.NoError(e.t, err)
	require.NoError(e.t, w.Close())
}

func (e *truncEnv) readRemote(name string) string {
	r, err := e.ext.OpenRead(e.remote(name))
	require.NoError(e.t, err)
	defer r.Close()
	var out []byte
	buf := make([]byte, 65536)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF || (err == nil && n == 0) {
			return string(out)
		}
		require.NoError(e.t, err)
	}
}

func (e *truncEnv) mountSize(name string) int64 {
	st, err := os.Stat(e.local(name))
	require.NoError(e.t, err)
	return st.Size()
}

// With no handle open, truncate(2) changes the file.
func TestTruncateByPathWithNoHandleOpen(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		for _, name := range []string{"zero.txt", "cut.txt", "grow.txt"} {
			e.writeExternal(name, "0123456789")
		}
		require.NoError(t, os.Truncate(e.local("zero.txt"), 0))
		require.NoError(t, os.Truncate(e.local("cut.txt"), 4))
		require.NoError(t, os.Truncate(e.local("grow.txt"), 14))
		assert.Equal(t, int64(0), e.mountSize("zero.txt"))
		assert.Equal(t, int64(4), e.mountSize("cut.txt"))
		assert.Equal(t, int64(14), e.mountSize("grow.txt"))
		assert.Equal(t, "", e.readRemote("zero.txt"))
		assert.Equal(t, "0123", e.readRemote("cut.txt"))
		assert.Equal(t, "0123456789\x00\x00\x00\x00", e.readRemote("grow.txt"))

		err := os.Truncate(e.local("missing.txt"), 0)
		assert.True(t, os.IsNotExist(err), "truncate of a missing file: %v", err)
	})
}

// A read handle held open does not keep a truncate by path from HopsFS.
func TestTruncateByPathWhileAReadHandleIsHeld(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		e.writeExternal("r.txt", "0123456789")
		r, err := os.Open(e.local("r.txt"))
		require.NoError(t, err)
		defer r.Close()
		head := make([]byte, 2)
		_, err = r.ReadAt(head, 0)
		require.NoError(t, err)

		require.NoError(t, os.Truncate(e.local("r.txt"), 4))
		assert.Equal(t, "0123", e.readRemote("r.txt"))
	})
}

// A size change through one handle does not leave the other handles owing a FLUSH: with a
// reader still open, a later truncate by path is published.
func TestTruncateByPathAfterAnFtruncateBesideAReader(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		e.writeExternal("m.txt", "0123456789")
		r, err := os.Open(e.local("m.txt"))
		require.NoError(t, err)
		defer r.Close()

		w, err := os.OpenFile(e.local("m.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, w.Truncate(8))
		require.NoError(t, w.Close())
		assert.Equal(t, "01234567", e.readRemote("m.txt"))

		require.NoError(t, os.Truncate(e.local("m.txt"), 4))
		assert.Equal(t, "0123", e.readRemote("m.txt"), "HopsFS with the reader still open")
	})
}

// Write, close, truncate by path with nothing between: the handle is closed for the caller
// while the mount may still hold it.
func TestTruncateByPathRightAfterAClose(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		const files = 20
		for i := 0; i < files; i++ {
			name := fmt.Sprintf("h%d.txt", i)
			require.NoError(t, os.WriteFile(e.local(name), []byte(strings.Repeat("y", 5000)), 0644))
			require.NoError(t, os.Truncate(e.local(name), 7))
		}
		for i := 0; i < files; i++ {
			assert.Equal(t, "yyyyyyy", e.readRemote(fmt.Sprintf("h%d.txt", i)))
		}
	})
}

// An open with O_TRUNC publishes nothing at its truncate: HopsFS keeps the old content until
// the writer closes.
func TestOpenWithTruncatePublishesAtItsClose(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		e.writeExternal("o.txt", "old content")
		overwrite := func(was, content string) {
			f, err := os.OpenFile(e.local("o.txt"), os.O_WRONLY|os.O_TRUNC, 0)
			require.NoError(t, err)
			assert.Equal(t, was, e.readRemote("o.txt"), "HopsFS while the truncating open is held")
			_, err = f.Write([]byte(content))
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
		overwrite("old content", "new")
		assert.Equal(t, "new", e.readRemote("o.txt"))
		// Again right after the close, while the mount may still hold the closed handle.
		overwrite("new", "newer")
		assert.Equal(t, "newer", e.readRemote("o.txt"))
	})
}

// A truncate by path while a handle that can write is open: HopsFS gets the size at that
// handle's close, with its bytes.
func TestTruncateByPathWhileAWriteHandleIsHeld(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		e.writeExternal("w.txt", "0123456789")
		w, err := os.OpenFile(e.local("w.txt"), os.O_WRONLY, 0)
		require.NoError(t, err)
		defer w.Close()

		require.NoError(t, os.Truncate(e.local("w.txt"), 4))
		assert.Equal(t, int64(4), e.mountSize("w.txt"))
		assert.Equal(t, "0123456789", e.readRemote("w.txt"), "HopsFS while the writer is open")

		_, err = w.WriteAt([]byte("Z"), 0)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		assert.Equal(t, "Z123", e.readRemote("w.txt"))
	})
}

// A truncate by path that fails after its own handle exists leaves HopsFS unchanged, and a
// retry lands: here the staged copy of a file over the download limit cannot be made.
func TestFailedTruncateByPathIsRetried(t *testing.T) {
	limit := StagingCacheMaxDownloadSize
	StagingCacheMaxDownloadSize = 4
	t.Cleanup(func() { StagingCacheMaxDownloadSize = limit })
	withTruncEnv(t, func(e *truncEnv) {
		e.writeExternal("f.txt", "0123456789")
		dir := StagingDir
		StagingDir = "/nonexistent-staging-dir"
		err := os.Truncate(e.local("f.txt"), 4)
		StagingDir = dir
		require.Error(t, err)
		assert.Equal(t, "0123456789", e.readRemote("f.txt"))

		require.NoError(t, os.Truncate(e.local("f.txt"), 4))
		assert.Equal(t, "0123", e.readRemote("f.txt"))
	})
}

// A file its owner may write and not read: an open with O_TRUNC and a truncate by path need
// write permission only, also while the mount holds the file's staged copy.
func TestTruncateOfAWriteOnlyFile(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		require.NoError(t, os.WriteFile(e.local("wo.txt"), []byte("0123456789"), 0644))
		require.NoError(t, os.Chmod(e.local("wo.txt"), 0200))

		require.NoError(t, os.Truncate(e.local("wo.txt"), 4), "truncate by path")
		f, err := os.OpenFile(e.local("wo.txt"), os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(t, err, "open with O_TRUNC")
		_, err = f.Write([]byte("new"))
		require.NoError(t, err)
		require.NoError(t, f.Close())

		require.NoError(t, e.ext.Chmod(e.remote("wo.txt"), 0644))
		assert.Equal(t, "new", e.readRemote("wo.txt"))
	})
}

// Which size changes the kernel sends with a file handle: ftruncate does; truncate(2) and the
// truncate of an open with O_TRUNC do not. Read from the mount's own log line.
func TestWhichSizeChangesCarryAFileHandle(t *testing.T) {
	withTruncEnv(t, func(e *truncEnv) {
		for _, name := range []string{"ft.txt", "tr.txt", "ot.txt"} {
			e.writeExternal(name, "0123456789")
		}
		logFile := filepath.Join(t.TempDir(), "mount.log")
		logger.InitLogger("info", false, logFile)
		defer logger.InitLogger("error", false, "")

		f, err := os.OpenFile(e.local("ft.txt"), os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, f.Truncate(4))
		require.NoError(t, f.Close())
		require.NoError(t, os.Truncate(e.local("tr.txt"), 4))
		g, err := os.OpenFile(e.local("ot.txt"), os.O_WRONLY|os.O_TRUNC, 0)
		require.NoError(t, err)
		require.NoError(t, g.Close())
		logger.InitLogger("error", false, "")

		logged, err := os.ReadFile(logFile)
		require.NoError(t, err)
		kind := map[string]string{}
		for _, line := range strings.Split(string(logged), "\n") {
			for _, name := range []string{"ft.txt", "tr.txt", "ot.txt"} {
				if !strings.Contains(line, e.remote(name)) {
					continue
				}
				if strings.Contains(line, "Truncate on a file handle") {
					kind[name] += "handle "
				}
				if strings.Contains(line, "Truncate without a file handle") {
					kind[name] += "none "
				}
			}
		}
		assert.Equal(t, "handle ", kind["ft.txt"], "ftruncate")
		assert.Equal(t, "none ", kind["tr.txt"], "truncate(2)")
		assert.Equal(t, "none ", kind["ot.txt"], "open with O_TRUNC")
		assert.Equal(t, "0123", e.readRemote("ft.txt"))
		assert.Equal(t, "0123", e.readRemote("tr.txt"))
		assert.Equal(t, "", e.readRemote("ot.txt"))
	})
}
