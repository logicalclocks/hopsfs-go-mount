// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/ugcache"
)

// setForTest sets *v to value until the test ends.
func setForTest[T any](t testing.TB, v *T, value T) {
	t.Helper()
	previous := *v
	*v = value
	t.Cleanup(func() { *v = previous })
}

func writeBackendFile(t testing.TB, accessor HdfsAccessor, path, content string, mode os.FileMode) {
	t.Helper()
	w, err := accessor.CreateFile(path, mode, true)
	require.NoError(t, err)
	_, err = w.Write([]byte(content))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	// The create applies the client's umask.
	require.NoError(t, accessor.Chmod(path, mode))
}

// A mount restricted to one prefix refuses mkdir, create and rename to a name
// outside it with EPERM, and the backend keeps no trace of the attempts. A file
// outside the prefix that the backend has can be neither removed nor renamed
// through the mount. Mkdir and rename inside the prefix go through.
func TestMountRefusesPathChangesOutsideAllowedPrefixes(t *testing.T) {
	backend := connectBackend(t)
	base := uniqueBackendBase("prefixes")
	ensureBackendDir(t, backend, base+"/allowed", base)
	writeBackendFile(t, backend, base+"/allowed/file", "content", 0644)
	writeBackendFile(t, backend, base+"/outside", "content", 0644)

	prefix := strings.TrimPrefix(base, "/") + "/allowed"
	withMountAndPrefixes(t, base, DelaySyncUntilClose, []string{prefix}, func(mnt string, _ HdfsAccessor) {
		assert.ErrorIs(t, os.Mkdir(filepath.Join(mnt, "hidden"), 0755), syscall.EPERM)
		_, err := os.Create(filepath.Join(mnt, "hidden"))
		assert.ErrorIs(t, err, syscall.EPERM)
		assert.ErrorIs(t, os.Rename(filepath.Join(mnt, "allowed", "file"), filepath.Join(mnt, "hidden")), syscall.EPERM)
		assert.ErrorIs(t, os.Rename(filepath.Join(mnt, "allowed"), filepath.Join(mnt, "hidden")), syscall.EPERM)

		_, err = backend.Stat(base + "/hidden")
		assert.ErrorIs(t, err, syscall.ENOENT)
		_, err = backend.Stat(base + "/allowed/file")
		assert.NoError(t, err)

		assert.Error(t, os.Remove(filepath.Join(mnt, "outside")))
		assert.Error(t, os.Rename(filepath.Join(mnt, "outside"), filepath.Join(mnt, "allowed", "moved")))
		_, err = backend.Stat(base + "/outside")
		assert.NoError(t, err)
		_, err = backend.Stat(base + "/allowed/moved")
		assert.ErrorIs(t, err, syscall.ENOENT)

		assert.NoError(t, os.Mkdir(filepath.Join(mnt, "allowed", "child"), 0755))
		assert.NoError(t, os.Rename(filepath.Join(mnt, "allowed", "file"), filepath.Join(mnt, "allowed", "child", "file")))
		_, err = backend.Stat(base + "/allowed/child/file")
		assert.NoError(t, err)
	})
}

// The mount point shows the mode, owner and group the mount maps from the
// mounted directory, and follows a chmod and a chown of it in HopsFS once the
// attrs expire.
func TestMountRootShowsTheMountedDirectory(t *testing.T) {
	setForTest(t, &CacheAttrsTimeDuration, time.Second)
	// Owners with no local account map to nobody, not to the daemon's own uid.
	setForTest(t, &ugcache.FallBackUID, 65534)
	setForTest(t, &ugcache.FallBackGID, 65534)
	backend := connectBackend(t)
	base := uniqueBackendBase("root")
	ensureBackendDir(t, backend, base, base)
	require.NoError(t, backend.Chmod(base, 0751))

	matchesBackend := func(mnt string) {
		t.Helper()
		want, err := backend.Stat(base)
		require.NoError(t, err)
		fi, err := os.Stat(mnt)
		require.NoError(t, err)
		st := fi.Sys().(*syscall.Stat_t)
		assert.Equal(t, want.Mode.Perm(), fi.Mode().Perm())
		assert.Equal(t, want.Uid, st.Uid)
		assert.Equal(t, want.Gid, st.Gid)
	}

	withMount(t, base, DelaySyncUntilClose, func(mnt string, _ HdfsAccessor) {
		matchesBackend(mnt)

		before, err := backend.Stat(base)
		require.NoError(t, err)
		require.NoError(t, backend.Chmod(base, 0750))
		require.NoError(t, backend.Chown(base, "daemon", "daemon"))
		after, err := backend.Stat(base)
		require.NoError(t, err)
		require.NotEqual(t, before.Uid, after.Uid, "the chown must change the local owner")
		time.Sleep(2 * CacheAttrsTimeDuration)
		matchesBackend(mnt)
	})
}
