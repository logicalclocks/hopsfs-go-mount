// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse/fs/fstestutil"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Mounts a file system with a mocked backend, so it needs /dev/fuse and no
// HopsFS. The worker's goroutines are not started: the test runs its two jobs
// itself, against the kernel's real answers.
func TestWorkerAgainstTheKernel(t *testing.T) {
	// More entries than one read of os.ReadDir holds, so the listing below
	// has reads READDIRPLUS does not answer.
	const files = 500
	mockCtrl := gomock.NewController(t)
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	hdfsAccessor.EXPECT().Stat(gomock.Any()).DoAndReturn(func(path string) (Attrs, error) {
		name := filepath.Base(path)
		switch {
		case path == "/" || path == "/held" || path == "/listed":
			return Attrs{Name: name, Mode: os.ModeDir | 0755}, nil
		case strings.HasPrefix(name, "f"):
			return Attrs{Name: name, Mode: 0644}, nil
		}
		return Attrs{}, syscall.ENOENT
	}).AnyTimes()
	hdfsAccessor.EXPECT().ReadDir("/listed").DoAndReturn(func(string) ([]Attrs, error) {
		entries := make([]Attrs, files)
		for i := range entries {
			entries[i] = Attrs{Name: fmt.Sprintf("f%d", i), Mode: 0644}
		}
		return entries, nil
	}).AnyTimes()

	fileSystem, err := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(WallClock{}), WallClock{})
	require.Nil(t, err)
	tracker := fileSystem.tracker
	var heapLive atomic.Uint64
	tracker.heapLimit = func() uint64 { return 100 }
	tracker.heapLive = heapLive.Load
	tracker.collect = func() {}

	mnt, err := fstestutil.MountedT(t, fileSystem, nil, GetMountOptions(false)...)
	require.Nil(t, err)
	defer mnt.Close()
	tracker.invalidate = mnt.Server.InvalidateEntry

	counts := func() (unreferenced, heldFiles int) {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		return tracker.unreferenced.len, tracker.files.len
	}
	// tick is what the worker does every passInterval.
	tick := func(now time.Time) {
		tracker.measurePressure()
		tracker.pass(now)
	}
	statAll := func(dir string) {
		t.Helper()
		for i := 0; i < files; i++ {
			_, err := os.Stat(filepath.Join(mnt.Dir, dir, fmt.Sprintf("f%d", i)))
			require.Nil(t, err)
		}
	}

	// A listing makes a node for every entry. READDIRPLUS hands those of its
	// first read to the kernel; a program reading names only gets the rest
	// without attributes, so the kernel does not hold their nodes, and they
	// expire.
	entries, err := os.ReadDir(filepath.Join(mnt.Dir, "listed"))
	require.Nil(t, err)
	assert.Len(t, entries, files)
	unreferenced, linked := counts()
	assert.Equal(t, files, unreferenced+linked)
	assert.Greater(t, linked, 0)
	assert.Greater(t, unreferenced, 0)
	tick(time.Now().Add(time.Hour))
	unreferenced, heldFiles := counts()
	assert.Equal(t, 0, unreferenced)
	assert.Equal(t, linked, heldFiles)
	statAll("listed")

	// Above the eviction mark the kernel is asked for the files it holds. It
	// answers with FORGET, and the worker then detaches the nodes.
	statAll("held")
	_, heldFiles = counts()
	assert.Equal(t, 2*files, heldFiles)
	heapLive.Store(70)
	deadline := time.Now().Add(30 * time.Second)
	for heldFiles > 0 && time.Now().Before(deadline) {
		tick(time.Now())
		time.Sleep(50 * time.Millisecond)
		_, heldFiles = counts()
	}
	require.Equal(t, 0, heldFiles, "the kernel gave every file up")
	assert.GreaterOrEqual(t, tracker.stats.forgotten.Load(), int64(2*files))
	assert.False(t, tracker.refusesNewNodes())

	// The evicted files are looked up again like any other.
	heapLive.Store(0)
	tick(time.Now())
	statAll("held")
	statAll("listed")
	_, heldFiles = counts()
	assert.Equal(t, 2*files, heldFiles)

	// Above the refusal mark a lookup of a file the mount does not hold fails.
	heapLive.Store(95)
	tick(time.Now())
	_, err = os.Stat(filepath.Join(mnt.Dir, "held", "fnew"))
	assert.ErrorIs(t, err, syscall.ENOMEM)
	heapLive.Store(0)
	tick(time.Now())
	_, err = os.Stat(filepath.Join(mnt.Dir, "held", "fnew"))
	assert.Nil(t, err)
}
