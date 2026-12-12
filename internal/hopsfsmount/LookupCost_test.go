// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// Integration tests of which connector a call takes and of lookups in one directory, against a
// real HopsFS (NAMENODE_ADDRESS). The directory nodes are called directly, so no kernel lock
// orders the calls. Calls are counted by a wrapper around the real accessor.

import (
	"context"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// statCountingAccessor passes every call to the real accessor and counts Stat per path. onStat,
// when set, runs before each Stat.
type statCountingAccessor struct {
	HdfsAccessor
	mu     sync.Mutex
	stats  map[string]int
	onStat func(path string)
}

func (c *statCountingAccessor) Stat(p string) (Attrs, error) {
	c.mu.Lock()
	c.stats[p]++
	hook := c.onStat
	c.mu.Unlock()
	if hook != nil {
		hook(p)
	}
	return c.HdfsAccessor.Stat(p)
}

func newTestConnector(t *testing.T) HdfsAccessor {
	initTestProcess(t)
	tlsEnabled, err := testTLSEnabled()
	require.NoError(t, err)
	accessor, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(t, err)
	t.Cleanup(func() { accessor.Close() })
	retryPolicy := NewDefaultRetryPolicy(WallClock{})
	retryPolicy.MaxAttempts = 1
	return NewFaultTolerantHdfsAccessor(accessor, retryPolicy)
}

func connected(connector HdfsAccessor) bool {
	impl := connector.(*FaultTolerantHdfsAccessor).Impl.(*HdfsAccessorImpl)
	impl.MetadataClientMutex.Lock()
	defer impl.MetadataClientMutex.Unlock()
	return impl.MetadataClient != nil
}

func within(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen within 10 s", what)
	}
}

// Calls made one at a time use one connector, so one namenode connection: the others dial only
// when calls overlap.
func TestConnectorsDialOnlyWhenCallsOverlap(t *testing.T) {
	connectors := []HdfsAccessor{newTestConnector(t), newTestConnector(t), newTestConnector(t)}
	fileSystem, err := NewFileSystem(connectors, "/", []string{"*"}, true, false, NewDefaultRetryPolicy(WallClock{}), WallClock{})
	require.NoError(t, err)

	for i := 0; i < 10; i++ {
		_, err := fileSystem.getDFSConnector().Stat("/")
		require.NoError(t, err)
	}
	dialed := 0
	for _, connector := range connectors {
		if connected(connector) {
			dialed++
		}
	}
	require.Equal(t, 1, dialed, "connectors that dialed the namenode for 10 calls one at a time")

	// A call that overlaps one on the first connector takes the second.
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	first := &statCountingAccessor{HdfsAccessor: connectors[0], stats: map[string]int{}}
	first.onStat = func(string) { once.Do(func() { close(held); <-release }) }
	fileSystem.HdfsAccessors[0] = first
	done := make(chan error, 1)
	go func() {
		_, err := fileSystem.getDFSConnector().Stat("/")
		done <- err
	}()
	within(t, held, "the first connector taking a call")
	_, err = fileSystem.getDFSConnector().Stat("/")
	close(release)
	require.NoError(t, err)
	require.NoError(t, <-done)
	assert.True(t, connected(connectors[1]), "the second connector took the overlapping call")
	assert.False(t, connected(connectors[2]))
}

// lookupEnv is a file system with two counted connectors and the node of a test directory
// holding the named files.
type lookupEnv struct {
	dir        *DirINode
	remote     string
	connectors []*statCountingAccessor
}

func (e *lookupEnv) onStat(hook func(p string)) {
	for _, c := range e.connectors {
		c.mu.Lock()
		c.onStat = hook
		c.mu.Unlock()
	}
}

func (e *lookupEnv) stats(p string) int {
	n := 0
	for _, c := range e.connectors {
		c.mu.Lock()
		n += c.stats[p]
		c.mu.Unlock()
	}
	return n
}

func newLookupEnv(t *testing.T, files ...string) *lookupEnv {
	ext := connectBackend(t)
	remote := uniqueBackendBase("lookup")
	if base := strings.TrimSpace(os.Getenv("HOPSFS_TEST_DIR")); base != "" {
		remote = path.Join(base, uniqueTestName("lookup"))
		require.NoError(t, ext.Mkdir(remote, 0755))
		t.Cleanup(func() { removeBackendRecursive(ext, remote) })
	} else {
		ensureBackendDir(t, ext, remote, remote)
	}
	for _, name := range files {
		w, err := ext.CreateFile(path.Join(remote, name), 0644, false)
		require.NoError(t, err)
		require.NoError(t, w.Close())
	}
	e := &lookupEnv{remote: remote}
	var connectors []HdfsAccessor
	for i := 0; i < 2; i++ {
		c := &statCountingAccessor{HdfsAccessor: newTestConnector(t), stats: map[string]int{}}
		e.connectors = append(e.connectors, c)
		connectors = append(connectors, c)
	}
	fileSystem, err := NewFileSystem(connectors, remote, []string{"*"}, false, false, NewDefaultRetryPolicy(WallClock{}), WallClock{})
	require.NoError(t, err)
	root, err := fileSystem.Root()
	require.NoError(t, err)
	e.dir = root.(*DirINode)
	return e
}

// Lookups of two names in one directory are in HopsFS at the same time.
func TestLookupsOfTwoNamesInOneDirectoryOverlap(t *testing.T) {
	e := newLookupEnv(t, "a.txt", "b.txt")
	require.NotEqual(t, e.dir.nameLockIndex("a.txt"), e.dir.nameLockIndex("b.txt"), "the two names share a name lock")

	// Each Stat of the two files waits, at most 5 s, until both are in flight.
	var mu sync.Mutex
	inFlight, peak := 0, 0
	both := make(chan struct{})
	e.onStat(func(p string) {
		mu.Lock()
		inFlight++
		if inFlight > peak {
			peak = inFlight
		}
		if inFlight == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
		case <-time.After(5 * time.Second):
		}
		mu.Lock()
		inFlight--
		mu.Unlock()
	})

	var wg sync.WaitGroup
	for _, name := range []string{"a.txt", "b.txt"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			_, err := e.dir.Lookup(context.Background(), name)
			assert.NoError(t, err)
		}(name)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 2, peak, "lookups of two names of one directory in a Stat at once")
}

// Two lookups of one name that is not cached stat it once: the second waits for the first and
// finds its node.
func TestTwoLookupsOfOneNameStatOnce(t *testing.T) {
	e := newLookupEnv(t, "same.txt")
	inStat := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	e.onStat(func(p string) {
		once.Do(func() { close(inStat); <-release })
	})

	var wg sync.WaitGroup
	nodes := make([]fs.Node, 2)
	for i := range nodes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			node, err := e.dir.Lookup(context.Background(), "same.txt")
			assert.NoError(t, err)
			nodes[i] = node
		}(i)
	}
	within(t, inStat, "a lookup reaching its Stat")
	time.Sleep(300 * time.Millisecond) // the other lookup is at the name lock, or in a Stat of its own
	close(release)
	wg.Wait()

	assert.Equal(t, 1, e.stats(path.Join(e.remote, "same.txt")), "Stat calls for two lookups of one name")
	assert.Same(t, nodes[0], nodes[1])
}

// While a lookup of one name is in HopsFS, a remove in that directory waits for it, and a lookup
// of another name does not.
func TestRemoveWaitsForARunningLookup(t *testing.T) {
	e := newLookupEnv(t, "held.txt", "other.txt", "gone.txt")
	require.NotEqual(t, e.dir.nameLockIndex("held.txt"), e.dir.nameLockIndex("other.txt"), "the two names share a name lock")

	inStat := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	e.onStat(func(p string) {
		if p == path.Join(e.remote, "held.txt") {
			once.Do(func() { close(inStat); <-release })
		}
	})

	ctx := context.Background()
	lookupDone := make(chan struct{})
	go func() {
		defer close(lookupDone)
		_, err := e.dir.Lookup(ctx, "held.txt")
		assert.NoError(t, err)
	}()
	within(t, inStat, "the lookup reaching its Stat")

	otherDone := make(chan struct{})
	go func() {
		defer close(otherDone)
		_, err := e.dir.Lookup(ctx, "other.txt")
		assert.NoError(t, err)
	}()
	within(t, otherDone, "a lookup of another name beside the held one")

	removeDone := make(chan struct{})
	go func() {
		defer close(removeDone)
		assert.NoError(t, e.dir.Remove(ctx, &fuse.RemoveRequest{Name: "gone.txt"}))
	}()
	select {
	case <-removeDone:
		t.Fatal("the remove returned while a lookup was running in its directory")
	case <-time.After(500 * time.Millisecond):
	}

	close(release)
	within(t, lookupDone, "the lookup returning")
	within(t, removeDone, "the remove returning")
	_, err := e.dir.Lookup(ctx, "gone.txt")
	assert.Equal(t, syscall.ENOENT, err, "gone.txt is removed")
}
