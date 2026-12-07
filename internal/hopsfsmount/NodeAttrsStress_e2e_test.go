// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Creates, writes, renames, removes, lists and stats files in one directory,
// and renames a directory in it back and forth, all at once through the
// mount. Under go test -race it finds operations that reach a node's cached
// attributes or parent under different locks (HOPSFS-463). A writer renames
// or removes a file only after closing it, so no close follows a rename of
// its open file (HOPSFS-464). The only error allowed is a name gone between
// the listing that returned it, or a rename of the directory, and its stat.
func TestConcurrentNamespaceChangesThroughTheMount(t *testing.T) {
	const writers, filesPerWriter = 4, 25
	const listers, statters = 2, 2
	const dirRoundTrips = 25
	const filesInSubdir = 5

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, _ HdfsAccessor) {
		dir, _ := uniqueTestPath(mountPoint, "concurrent_namespace")
		require.NoError(t, os.Mkdir(dir, 0755))
		defer os.RemoveAll(dir)
		sub, movedSub := filepath.Join(dir, "s"), filepath.Join(dir, "s2")
		require.NoError(t, os.Mkdir(sub, 0755))
		for i := 0; i < filesInSubdir; i++ {
			require.NoError(t, createFile(filepath.Join(sub, fmt.Sprintf("x%d", i)), "x"))
		}

		failUnlessGone := func(op string, err error) {
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s: %v", op, err)
			}
		}

		var writersRunning, others sync.WaitGroup
		writersDone := make(chan struct{})
		running := func() bool {
			select {
			case <-writersDone:
				return false
			default:
				return true
			}
		}

		for w := 0; w < writers; w++ {
			writersRunning.Add(1)
			go func(w int) {
				defer writersRunning.Done()
				for n := 0; n < filesPerWriter; n++ {
					name := filepath.Join(dir, fmt.Sprintf("w%d-%d", w, n))
					if err := os.WriteFile(name, []byte(name), 0644); err != nil {
						t.Errorf("write %s: %v", name, err)
						return
					}
					if err := os.Rename(name, name+".done"); err != nil {
						t.Errorf("rename %s: %v", name, err)
						return
					}
					if err := os.Remove(name + ".done"); err != nil {
						t.Errorf("remove %s.done: %v", name, err)
						return
					}
				}
			}(w)
		}

		var lastListing atomic.Pointer[[]string]
		for l := 0; l < listers; l++ {
			others.Add(1)
			go func() {
				defer others.Done()
				for running() {
					entries, err := os.ReadDir(dir)
					if err != nil {
						t.Errorf("list %s: %v", dir, err)
						return
					}
					names := make([]string, 0, len(entries))
					for _, e := range entries {
						names = append(names, e.Name())
						_, err := e.Info()
						failUnlessGone("stat of listed "+e.Name(), err)
					}
					lastListing.Store(&names)
				}
			}()
		}

		for s := 0; s < statters; s++ {
			others.Add(1)
			go func() {
				defer others.Done()
				for running() {
					if names := lastListing.Load(); names != nil {
						for _, name := range *names {
							_, err := os.Stat(filepath.Join(dir, name))
							failUnlessGone("stat "+name, err)
						}
					}
					for i := 0; i < filesInSubdir; i++ {
						for _, d := range []string{sub, movedSub} {
							_, err := os.Stat(filepath.Join(d, fmt.Sprintf("x%d", i)))
							failUnlessGone("stat in "+d, err)
						}
					}
				}
			}()
		}

		others.Add(1)
		go func() {
			defer others.Done()
			for i := 0; i < dirRoundTrips; i++ {
				if err := os.Rename(sub, movedSub); err != nil {
					t.Errorf("rename %s: %v", sub, err)
					return
				}
				if err := os.Rename(movedSub, sub); err != nil {
					t.Errorf("rename %s: %v", movedSub, err)
					return
				}
			}
		}()

		writersRunning.Wait()
		close(writersDone)
		others.Wait()

		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		assert.Equal(t, []string{"s"}, names)
		inSub, err := os.ReadDir(sub)
		require.NoError(t, err)
		assert.Len(t, inSub, filesInSubdir)
	})
}
