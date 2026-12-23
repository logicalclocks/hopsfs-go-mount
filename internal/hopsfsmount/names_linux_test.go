// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of names HopsFS cannot hold, against a real HopsFS (NAMENODE_ADDRESS).
// Results are read back through a second client.

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestANameHopsFSCannotHoldIsRefusedAtOnce(t *testing.T) {
	names := map[string]string{
		"Greek":             "\u03b1.txt",
		"emoji":             "e\U0001F600.txt",
		"Chinese":           "\u62a5\u544a.txt",
		"umlaut in 2 parts": "u\u0308.txt",
		"macOS screenshot":  "Screenshot 9.41\u202fAM.png",
		"dash":              "notes \u2013 draft.md",
		"control character": "a\u0085.txt",
		"not UTF-8":         "caf\xe9.txt",
		"colon":             "a:b.txt",
	}
	steps := map[string]func(e *openEnv, dir, name string) error{
		"stat": func(e *openEnv, dir, name string) error { _, err := os.Stat(e.local(dir + "/" + name)); return err },
		"save": func(e *openEnv, dir, name string) error {
			return os.WriteFile(e.local(dir+"/"+name), []byte("x"), 0644)
		},
		"mkdir": func(e *openEnv, dir, name string) error { return os.Mkdir(e.local(dir+"/"+name), 0755) },
		"rename": func(e *openEnv, dir, name string) error {
			return os.Rename(e.local(dir+"/plain"), e.local(dir+"/"+name))
		},
	}
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		for what, name := range names {
			for step, fn := range steps {
				dir := strings.ReplaceAll(what+" "+step, " ", "-")
				require.NoError(t, os.Mkdir(e.local(dir), 0755))
				e.writeLocal(dir+"/plain", "plain")
				want := syscall.EINVAL
				if step == "stat" {
					want = syscall.ENOENT
				}
				assert.ErrorIs(t, fn(e, dir, name), want, dir)
				infos, err := e.ext.ReadDir(e.remote(dir))
				require.NoError(t, err)
				if assert.Len(t, infos, 1, dir) {
					assert.Equal(t, "plain", infos[0].Name(), dir)
				}
			}
		}
		e.writeLocal("caf\u00e9 \u00fc.txt", "Latin-1")
		assert.Equal(t, "Latin-1", e.readRemote("caf\u00e9 \u00fc.txt"))
	})
}

// The namenode's own refusal, on calls the mount does not check first, under the retries a mount has.
func TestTheNamenodesRefusalOfANameIsNotTriedAgain(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		tlsEnabled, err := testTLSEnabled()
		require.NoError(t, err)
		acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
		require.NoError(t, err)
		dfs := NewFaultTolerantHdfsAccessor(acc, NewDefaultRetryPolicy(WallClock{}))
		name := e.remote("\u03b1.txt")
		calls := map[string]func() error{
			"stat":   func() error { _, err := dfs.Stat(name); return err },
			"mkdir":  func() error { return dfs.Mkdir(name, 0755) },
			"chmod":  func() error { return dfs.Chmod(name, 0600) },
			"remove": func() error { return dfs.Remove(name) },
			"rename": func() error { return dfs.Rename2(name, e.remote("plain"), 0) },
		}
		var wg sync.WaitGroup
		for what, call := range calls {
			wg.Add(1)
			go func() {
				defer wg.Done()
				start := time.Now()
				assert.Equal(t, syscall.EINVAL, call(), what)
				assert.Less(t, time.Since(start), 2*time.Second, what)
			}()
		}
		wg.Wait()
	})
}

// takesName against HopsFS itself: it takes a character exactly when a directory made with it, past
// the mount, is listed under the name it was given.
func TestTheRuleForNamesIsHopsFSs(t *testing.T) {
	withOpenEnv(t, func(t *testing.T, e *openEnv) {
		given := map[string]bool{}
		for r := rune(1); r <= 0x17F; r++ {
			if r == '/' {
				continue
			}
			name := fmt.Sprintf("%03x%c", r, r)
			given[name] = e.ext.Mkdir(e.remote(name), 0755) == nil
		}
		infos, err := e.ext.ReadDir(e.dir)
		require.NoError(t, err)
		listed := map[string]bool{}
		for _, fi := range infos {
			listed[fi.Name()] = true
		}
		for name, made := range given {
			assert.Equal(t, made && listed[name], takesName(name), "%q", name)
		}
	})
}
