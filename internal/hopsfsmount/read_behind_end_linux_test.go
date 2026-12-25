// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A read that begins at the end of a file or behind it gives 0 bytes and no error, and the program goes on with the
// file. HOPSFS_TEST_DIR is a folder on HopsFS that the test may write to; the root when it is not set.
func TestAReadBehindTheEndIsEmpty(t *testing.T) {
	dir := os.Getenv("HOPSFS_TEST_DIR")
	if dir == "" {
		dir = "/"
	}
	// No local copy of the files: a read goes to HopsFS, as with every file that is too large for a copy.
	kept, loaded := StagingCacheMaxFileSize, StagingCacheMaxDownloadSize
	StagingCacheMaxFileSize, StagingCacheMaxDownloadSize = 1, 1
	defer func() { StagingCacheMaxFileSize, StagingCacheMaxDownloadSize = kept, loaded }()
	withMount(t, dir, false, func(mnt string, _ HdfsAccessor) {
		for _, size := range []int{4096, 128 << 10} { // in the database, and in a block
			content := strings.Repeat("0123456789abcdef", size/16)
			name := filepath.Join(mnt, uniqueTestName("behindTheEnd"))
			require.NoError(t, os.WriteFile(name, []byte(content), 0600))
			defer os.Remove(name)
			fd, err := syscall.Open(name, syscall.O_RDONLY, 0)
			require.NoError(t, err)
			defer syscall.Close(fd)
			b := make([]byte, 100)
			for _, behind := range []int{0, 1, 65536, 10 << 20} {
				n, err := syscall.Pread(fd, b, int64(size+behind))
				assert.NoError(t, err, "%d bytes behind the end", behind)
				assert.Zero(t, n, "%d bytes behind the end", behind)
				n, err = syscall.Pread(fd, b, int64(size-50))
				assert.NoError(t, err)
				assert.Equal(t, content[size-50:], string(b[:max(n, 0)]), "a read over the end")
			}
		}
	})
}
