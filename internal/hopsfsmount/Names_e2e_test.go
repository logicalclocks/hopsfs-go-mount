// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A refusal must not cost a retry cycle, whose first wait alone is a second.
const refusedWithin = 2 * time.Second

func TestNameHopsFSCannotHoldIsRefusedByTheMount(t *testing.T) {
	names := map[string]string{
		"Greek":       "\u03b1.txt",
		"Chinese":     "\u62a5\u544a.txt",
		"emoji":       "e\U0001F600.txt",
		"two parts":   "u\u0308.txt",
		"en dash":     "notes \u2013 draft.md",
		"C1 control":  "a\u0085.txt",
		"not UTF-8":   "caf\xe9.txt",
		"colon":       "a:b.txt",
		"nnbsp macOS": "Screenshot 9.41\u202fAM.png",
	}
	steps := map[string]func(dir, name string) error{
		"stat": func(dir, name string) error { _, err := os.Stat(filepath.Join(dir, name)); return err },
		"create": func(dir, name string) error {
			return os.WriteFile(filepath.Join(dir, name), []byte("x"), 0644)
		},
		"mkdir": func(dir, name string) error { return os.Mkdir(filepath.Join(dir, name), 0755) },
		"rename": func(dir, name string) error {
			return os.Rename(filepath.Join(dir, "plain"), filepath.Join(dir, name))
		},
	}

	withMount(t, "/", false, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		top := uniqueTestName("names")
		require.NoError(t, os.Mkdir(filepath.Join(mountPoint, top), 0755))
		defer os.RemoveAll(filepath.Join(mountPoint, top))

		i := 0
		for what, name := range names {
			for step, do := range steps {
				want := syscall.EILSEQ
				switch {
				case step == "stat":
					want = syscall.ENOENT
				case what == "colon":
					want = syscall.EINVAL
				}
				i++
				sub := fmt.Sprintf("%s/%d", top, i)
				dir := filepath.Join(mountPoint, sub)
				require.NoError(t, os.Mkdir(dir, 0755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "plain"), []byte("plain"), 0644))

				start := time.Now()
				err := do(dir, name)
				took := time.Since(start)

				assert.ErrorIs(t, err, want, "%s of %s", step, what)
				assert.Less(t, took, refusedWithin, "%s of %s", step, what)
				listed, err := hdfsAccessor.ReadDir("/" + sub)
				require.NoError(t, err)
				if assert.Len(t, listed, 1, "%s of %s", step, what) {
					assert.Equal(t, "plain", listed[0].Name, "%s of %s", step, what)
				}
			}
		}

		latin1 := "caf\u00e9 \u00fc.txt"
		require.NoError(t, os.WriteFile(filepath.Join(mountPoint, top, latin1), []byte("Latin-1"), 0644))
		attrs, err := hdfsAccessor.Stat(path.Join("/", top, latin1))
		require.NoError(t, err)
		assert.Equal(t, latin1, attrs.Name)
	})
}

// The calls the mount does not check itself, such as a delete of a name it
// was never asked to look up, get the namenode's refusal. With the retries a
// mount in production has, it must come back as EINVAL, which is not retried.
func TestNamenodesRefusalOfANameIsNotRetried(t *testing.T) {
	withMount(t, "/", false, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		dfs := NewFaultTolerantHdfsAccessor(hdfsAccessor, NewDefaultRetryPolicy(WallClock{}))
		top := "/" + uniqueTestName("names")
		require.NoError(t, hdfsAccessor.Mkdir(top, 0755))
		defer hdfsAccessor.Remove(top)
		name := path.Join(top, "\u03b1.txt")

		calls := map[string]func() error{
			"stat":   func() error { _, err := dfs.Stat(name); return err },
			"mkdir":  func() error { return dfs.Mkdir(name, 0755) },
			"chmod":  func() error { return dfs.Chmod(name, 0600) },
			"remove": func() error { return dfs.Remove(name) },
			"rename": func() error { return dfs.Rename2(name, path.Join(top, "plain"), 0) },
		}
		for what, call := range calls {
			start := time.Now()
			err := call()
			assert.Equal(t, syscall.EINVAL, err, what)
			assert.Less(t, time.Since(start), refusedWithin, what)
		}
	})
}

// hopsFSHoldsName is a copy of HopsFS' rule. This holds it to HopsFS itself:
// a character is held exactly when a directory made with it, past the mount,
// is listed under the name it was given.
func TestNameRuleMatchesHopsFS(t *testing.T) {
	withMount(t, "/", false, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		top := uniqueTestName("names")
		require.NoError(t, hdfsAccessor.Mkdir("/"+top, 0755))
		defer os.RemoveAll(filepath.Join(mountPoint, top))

		made := map[string]bool{}
		for r := rune(1); r <= 0x17F; r++ {
			if r == '/' {
				continue
			}
			// The hex prefix keeps "." and names that differ only in a
			// trailing space or in case apart.
			name := fmt.Sprintf("%03x%c", r, r)
			made[name] = hdfsAccessor.Mkdir(path.Join("/", top, name), 0755) == nil
		}

		entries, err := hdfsAccessor.ReadDir("/" + top)
		require.NoError(t, err)
		listed := map[string]bool{}
		for _, entry := range entries {
			listed[entry.Name] = true
		}
		for name, wasMade := range made {
			assert.Equal(t, wasMade && listed[name], hopsFSHoldsName(name), "%q", name)
		}
	})
}
