// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
)

type invalidation struct {
	parent fs.Node
	name   string
}

// trackerFixture is a file system with no backend, a settable heap reading
// and a record of what the kernel was asked to drop.
type trackerFixture struct {
	clock       *MockClock
	fs          *FileSystem
	root        *DirINode
	tracker     *nodeTracker
	heapLive    uint64
	collections int
	invalidated []invalidation
}

func newTrackerFixture(t *testing.T) *trackerFixture {
	f := &trackerFixture{clock: &MockClock{}}
	f.fs, _ = NewFileSystem(nil, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(f.clock), f.clock)
	root, err := f.fs.Root()
	assert.Nil(t, err)
	f.root = root.(*DirINode)
	f.tracker = f.fs.tracker
	f.tracker.heapLimit = func() uint64 { return 100 }
	f.tracker.evictPercent, f.tracker.refusePercent = 65, 85
	f.tracker.heapLive = func() uint64 { return f.heapLive }
	f.tracker.collect = func() { f.collections++ }
	f.tracker.invalidate = func(parent fs.Node, name string) error {
		f.invalidated = append(f.invalidated, invalidation{parent, name})
		return nil
	}
	return f
}

func (f *trackerFixture) listed(dir *DirINode, name string) fs.Node {
	return dir.addOrUpdateChild(dir, name, Attrs{Name: name, Mode: 0644, Expires: f.clock.Now().Add(CacheAttrsTimeDuration)}, true)
}

func (f *trackerFixture) file(dir *DirINode, name string) *FileINode {
	file := dir.addOrUpdateChildInodeAttrs("test", name, Attrs{Name: name, Mode: 0644}).(*FileINode)
	if !file.Register() {
		panic("new file was refused")
	}
	return file
}

func (f *trackerFixture) dir(parent *DirINode, name string) *DirINode {
	dir := parent.addOrUpdateChildInodeAttrs("test", name, Attrs{Name: name, Mode: os.ModeDir | 0755}).(*DirINode)
	if !dir.Register() {
		panic("new directory was refused")
	}
	return dir
}

// pass is one tick of the worker: a pressure measurement and a pass.
func (f *trackerFixture) pass() {
	f.tracker.measurePressure()
	f.tracker.pass(f.clock.Now())
}

func TestListedNodeIsDroppedWhenItsAttributesExpire(t *testing.T) {
	f := newTrackerFixture(t)
	node := f.listed(f.root, "a")
	assert.NotNil(t, node)

	f.clock.NotifyTimeElapsed(CacheAttrsTimeDuration - time.Second)
	f.pass()
	assert.Equal(t, node, f.root.getChildInode("test", "a"))

	f.clock.NotifyTimeElapsed(2 * time.Second)
	f.pass()
	assert.Nil(t, f.root.getChildInode("test", "a"))
	assert.Nil(t, f.root.children, "an emptied children map is released")
	assert.False(t, node.(*FileINode).Register(), "a dropped node must not reach the kernel")
}

func TestNodeTheKernelHoldsOutlivesItsAttributes(t *testing.T) {
	f := newTrackerFixture(t)
	node := f.listed(f.root, "a").(*FileINode)
	assert.True(t, node.Register())

	f.clock.NotifyTimeElapsed(time.Hour)
	f.pass()
	assert.Equal(t, fs.Node(node), f.root.getChildInode("test", "a"))

	node.Unregister()
	f.pass()
	assert.Nil(t, f.root.getChildInode("test", "a"))
}

func TestForgottenNodeIsAbsentBeforeTheWorkerDetachesIt(t *testing.T) {
	f := newTrackerFixture(t)
	old := f.file(f.root, "a")
	old.Unregister()

	assert.False(t, old.Register())
	assert.Nil(t, f.root.getChildInode("test", "a"))
	replacement := f.root.addOrUpdateChildInodeAttrs("test", "a", Attrs{Name: "a", Mode: 0644})
	assert.NotSame(t, old, replacement)

	f.pass()
	assert.Equal(t, replacement, f.root.getChildInode("test", "a"), "the late detach of the old node must leave the new one")
}

func TestLateForgetLeavesARecreatedFile(t *testing.T) {
	f := newTrackerFixture(t)
	old := f.file(f.root, "a")
	f.root.removeChildInode("test", "a")
	recreated := f.file(f.root, "a")

	old.Unregister()
	f.pass()
	assert.Equal(t, fs.Node(recreated), f.root.getChildInode("test", "a"))
}

func TestListingStopsCreatingNodesAtTheCap(t *testing.T) {
	f := newTrackerFixture(t)
	f.tracker.maxUnreferenced = 2
	assert.NotNil(t, f.listed(f.root, "a"))
	assert.NotNil(t, f.listed(f.root, "b"))
	assert.Nil(t, f.listed(f.root, "c"))
	assert.Nil(t, f.root.getChildInode("test", "c"))

	assert.NotNil(t, f.listed(f.root, "a"), "an entry that already has a node keeps it")
}

func TestTypeChangeReplacesTheNode(t *testing.T) {
	f := newTrackerFixture(t)
	file := f.listed(f.root, "a")
	dir := f.root.addOrUpdateChildInodeAttrs("test", "a", Attrs{Name: "a", Mode: os.ModeDir | 0755})
	assert.IsType(t, &DirINode{}, dir)
	assert.False(t, file.(*FileINode).Register())
	assert.Equal(t, 0, f.tracker.unreferenced.len)
}

func TestOldestClosedFilesAreEvictedAboveTheEvictionMark(t *testing.T) {
	f := newTrackerFixture(t)
	dir := f.dir(f.root, "dir")
	open := f.file(dir, "open")
	open.activeHandles = []*FileHandle{{}}
	f.file(dir, "closed")
	renamed := f.file(dir, "renamed")
	dir.removeChildIfSame("renamed", renamed)

	f.heapLive = 65
	f.pass()
	assert.Empty(t, f.invalidated, "no eviction at the mark")

	f.heapLive = 66
	f.pass()
	assert.Equal(t, []invalidation{{dir, "closed"}}, f.invalidated, "neither the open file, nor the renamed one, nor the directory")

	f.heapLive = 65
	f.pass()
	assert.Len(t, f.invalidated, 1)
}

func TestNewNodesAreRefusedFromTheRefuseMarkUntilBelowTheEvictionMark(t *testing.T) {
	f := newTrackerFixture(t)

	f.heapLive = 85
	f.pass()
	assert.False(t, f.tracker.refusesNewNodes())

	f.heapLive = 86
	f.pass()
	assert.True(t, f.tracker.refusesNewNodes())

	f.heapLive = 70
	f.pass()
	assert.True(t, f.tracker.refusesNewNodes(), "between the marks a refusal that started goes on")

	f.heapLive = 65
	f.pass()
	assert.False(t, f.tracker.refusesNewNodes())
	assert.Equal(t, int64(2), f.tracker.stats.outOfMemory.Load())
}

// The Go memory limit is soft, so the live heap can be above 100% of it.
func TestRefusePercentOf100TurnsRefusalOff(t *testing.T) {
	f := newTrackerFixture(t)
	f.tracker.refusePercent = 100
	f.heapLive = 150
	f.pass()
	assert.False(t, f.tracker.refusesNewNodes())
	assert.True(t, f.tracker.evicting.Load())
}

func TestListedNodesAreDroppedAndNotMadeUnderPressure(t *testing.T) {
	f := newTrackerFixture(t)
	listed := f.listed(f.root, "listed")
	held := f.file(f.root, "held")

	f.heapLive = 66
	f.pass()
	f.pass()
	assert.Equal(t, 0, f.tracker.unreferenced.len, "dropped before its attributes expire")
	assert.True(t, nodeIsDead(listed))
	assert.Nil(t, f.root.getChildInode("test", "listed"))
	assert.Equal(t, fs.Node(held), f.root.getChildInode("test", "held"))
	assert.Nil(t, f.listed(f.root, "another"))

	f.heapLive = 65
	f.pass()
	assert.NotNil(t, f.listed(f.root, "another"))
}

// An open holds the handle lock for the length of a download.
func TestEvictionSkipsAFileThatIsBeingOpenedWithoutWaiting(t *testing.T) {
	f := newTrackerFixture(t)
	busy := f.file(f.root, "busy")
	f.file(f.root, "idle")
	busy.lockFileHandles()
	defer busy.unlockFileHandles()

	f.heapLive = 66
	f.pass()
	assert.Equal(t, []invalidation{{f.root, "idle"}}, f.invalidated)
}

// Without a collection the live heap reading never changes, so a mount that
// refuses all new work would refuse it for ever.
func TestLiveHeapIsMeasuredAgainWhileUnderPressure(t *testing.T) {
	f := newTrackerFixture(t)
	f.heapLive = 50
	for i := 0; i < 2*collectEveryMeasurements; i++ {
		f.pass()
	}
	assert.Equal(t, 0, f.collections, "no forced collection without pressure")

	f.heapLive = 70
	for i := 0; i < 2*collectEveryMeasurements; i++ {
		f.pass()
	}
	assert.Equal(t, 2, f.collections)

	f.heapLive = 90
	f.pass()
	f.collections = 0
	for i := 0; i < 2*collectEveryMeasurementsRefusing; i++ {
		f.pass()
	}
	assert.Equal(t, 2, f.collections, "more often while new nodes are refused")
}

func TestNoEvictionAndNoRefusalWithoutAMemoryLimit(t *testing.T) {
	f := newTrackerFixture(t)
	f.tracker.heapLimit = func() uint64 { return 0 }
	f.file(f.root, "a")
	f.heapLive = 1 << 40
	f.pass()
	assert.Empty(t, f.invalidated)
	assert.False(t, f.tracker.refusesNewNodes())
}

func TestRequestsForNewNodesFailWithENOMEMWhileRefusing(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	fileSystem, _ := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	rootNode, _ := fileSystem.Root()
	root := rootNode.(*DirINode)
	known := root.addOrUpdateChildInodeAttrs("test", "known", Attrs{Name: "known", Mode: 0644, Expires: mockClock.Now().Add(time.Hour)})
	fileSystem.tracker.refusing.Store(true)

	// No backend call is expected on the mock.
	_, err := root.Lookup(nil, "unknown")
	assert.Equal(t, syscall.ENOMEM, err)
	_, err = root.ReadDirAll(nil)
	assert.Equal(t, syscall.ENOMEM, err)
	_, err = root.Mkdir(nil, &fuse.MkdirRequest{Name: "newdir"})
	assert.Equal(t, syscall.ENOMEM, err)
	_, _, err = root.Create(nil, &fuse.CreateRequest{Name: "newfile"}, &fuse.CreateResponse{})
	assert.Equal(t, syscall.ENOMEM, err)

	node, err := root.Lookup(nil, "known")
	assert.Nil(t, err)
	assert.Equal(t, known, node, "a node the mount holds is still served")
}

func TestRenamedNodeIsDetachedFromItsNewParent(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	fileSystem, _ := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	rootNode, _ := fileSystem.Root()
	root := rootNode.(*DirINode)
	dst := root.addOrUpdateChildInodeAttrs("test", "dst", Attrs{Name: "dst", Mode: os.ModeDir | 0755}).(*DirINode)
	file := root.addOrUpdateChildInodeAttrs("test", "old", Attrs{Name: "old", Mode: 0644}).(*FileINode)
	assert.True(t, file.Register())

	hdfsAccessor.EXPECT().Rename2("/old", "/dst/new", gomock.Any()).Return(nil)
	assert.Nil(t, root.renameInt(Rename, "old", "new", dst, 0))
	assert.Equal(t, fs.Node(file), dst.getChildInode("test", "new"))

	file.Unregister()
	fileSystem.tracker.pass(mockClock.Now())
	assert.Nil(t, dst.getChildInode("test", "new"))
}

func TestRenameDoesNotKeepASourceThatExpiredMeanwhile(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	fileSystem, _ := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	rootNode, _ := fileSystem.Root()
	root := rootNode.(*DirINode)
	expires := mockClock.Now().Add(CacheAttrsTimeDuration)
	listed := root.addOrUpdateChild(root, "old", Attrs{Name: "old", Mode: 0644, Expires: expires}, true)

	hdfsAccessor.EXPECT().Rename2("/old", "/new", gomock.Any()).DoAndReturn(func(string, string, interface{}) error {
		fileSystem.tracker.pass(expires.Add(time.Second))
		return nil
	})
	assert.Nil(t, root.renameInt(Rename, "old", "new", root, 0))
	assert.True(t, nodeIsDead(listed))
	assert.False(t, root.hasChild("new", listed))
}

func TestListingFeedsTheLookupsThatFollow(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	fileSystem, _ := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	rootNode, _ := fileSystem.Root()
	root := rootNode.(*DirINode)

	expires := mockClock.Now().Add(CacheAttrsTimeDuration)
	hdfsAccessor.EXPECT().ReadDir("/").Return([]Attrs{
		{Name: "a", Mode: 0644, Expires: expires},
		{Name: "b", Mode: os.ModeDir | 0755, Expires: expires},
	}, nil)
	entries, err := root.ReadDirAll(nil)
	assert.Nil(t, err)
	assert.Len(t, entries, 2)
	assert.Equal(t, 2, fileSystem.tracker.unreferenced.len)

	// No Stat is expected on the mock: the listing answers this lookup.
	node, err := root.Lookup(nil, "a")
	assert.Nil(t, err)
	assert.True(t, node.(*FileINode).Register())
	assert.Equal(t, 1, fileSystem.tracker.unreferenced.len)
}

// attrRefreshFixture is a root directory with a file and a directory the
// kernel holds, both with expired attributes.
func attrRefreshFixture(t *testing.T) (*MockHdfsAccessor, *DirINode, *FileINode, *DirINode, time.Time) {
	mockCtrl := gomock.NewController(t)
	mockClock := &MockClock{}
	hdfsAccessor := NewMockHdfsAccessor(mockCtrl)
	hdfsAccessor.EXPECT().TryReserve().Return(true).AnyTimes()
	fileSystem, _ := NewFileSystem([]HdfsAccessor{hdfsAccessor}, "/", []string{"*"}, false, DelaySyncUntilClose, NewDefaultRetryPolicy(mockClock), mockClock)
	r, _ := fileSystem.Root()
	root := r.(*DirINode)
	expired := mockClock.Now().Add(-time.Second)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Inode: 10, Name: "f", Mode: 0644, Expires: expired}).(*FileINode)
	assert.True(t, file.Register())
	dir := root.addOrUpdateChildInodeAttrs("test", "d", Attrs{Inode: 20, Name: "d", Mode: os.ModeDir | 0755, Expires: expired}).(*DirINode)
	assert.True(t, dir.Register())
	return hdfsAccessor, root, file, dir, expired
}

// A failed stat drops the entry of a node the kernel still holds. A stat that
// succeeds afterwards, however often, must neither make a second node, which
// nothing would free, nor put the old one back: the name may belong to
// something else by then.
func TestAttrRefreshAfterAFailedOneLeavesTheNameFree(t *testing.T) {
	hdfsAccessor, root, file, dir, expired := attrRefreshFixture(t)
	for _, c := range []struct {
		name string
		node fs.Node
		mode os.FileMode
	}{{"f", file, 0644}, {"d", dir, os.ModeDir | 0755}} {
		hdfsAccessor.EXPECT().Stat("/"+c.name).Return(Attrs{}, syscall.ENOENT)
		assert.Equal(t, syscall.ENOENT, c.node.Attr(nil, &fuse.Attr{}))
		// Another client created the path again.
		hdfsAccessor.EXPECT().Stat("/"+c.name).Return(Attrs{Inode: 30, Name: c.name, Mode: c.mode, Expires: expired}, nil).Times(2)
		assert.Nil(t, c.node.Attr(nil, &fuse.Attr{}))
		assert.Nil(t, c.node.Attr(nil, &fuse.Attr{}))
		assert.Nil(t, root.children[c.name])

		hdfsAccessor.EXPECT().Stat("/"+c.name).Return(Attrs{Inode: 30, Name: c.name, Mode: c.mode}, nil)
		node, err := root.Lookup(nil, c.name)
		assert.Nil(t, err, "not answered from the not-found record of the failed stat")
		assert.NotEqual(t, c.node, node)
	}
	assert.True(t, file.is(nodeReferenced))
	assert.True(t, dir.is(nodeReferenced))
}

// Another client replaced a file by a directory, and a directory by a file.
func TestAttrRefreshUnmapsANodeWhoseTypeChangedOnTheBackend(t *testing.T) {
	hdfsAccessor, root, file, dir, expired := attrRefreshFixture(t)

	hdfsAccessor.EXPECT().Stat("/f").Return(Attrs{Inode: 30, Name: "f", Mode: os.ModeDir | 0755, Expires: expired}, nil)
	assert.Nil(t, file.Attr(nil, &fuse.Attr{}))
	assert.Nil(t, root.children["f"])
	hdfsAccessor.EXPECT().Stat("/f").Return(Attrs{Inode: 30, Name: "f", Mode: os.ModeDir | 0755}, nil)
	node, err := root.Lookup(nil, "f")
	assert.Nil(t, err)
	assert.IsType(t, &DirINode{}, node)

	hdfsAccessor.EXPECT().Stat("/d").Return(Attrs{Inode: 31, Name: "d", Mode: 0644, Expires: expired}, nil)
	assert.Nil(t, dir.Attr(nil, &fuse.Attr{}))
	assert.Nil(t, root.children["d"])
}

// A refresh of the same file or directory leaves it where it is.
func TestAttrRefreshKeepsTheNodeMapped(t *testing.T) {
	hdfsAccessor, root, file, dir, expired := attrRefreshFixture(t)
	hdfsAccessor.EXPECT().Stat("/f").Return(Attrs{Inode: 10, Name: "f", Mode: 0644, Size: 7, Expires: expired}, nil)
	attr := fuse.Attr{}
	assert.Nil(t, file.Attr(nil, &attr))
	assert.Equal(t, uint64(7), attr.Size)
	assert.True(t, root.hasChild("f", file))
	hdfsAccessor.EXPECT().Stat("/d").Return(Attrs{Inode: 20, Name: "d", Mode: os.ModeDir | 0755, Expires: expired}, nil)
	assert.Nil(t, dir.Attr(nil, &fuse.Attr{}))
	assert.True(t, root.hasChild("d", dir))
}

func TestNegativeCacheIsBounded(t *testing.T) {
	f := newTrackerFixture(t)
	for i := 0; i < 3*maxNegativeCacheEntries; i++ {
		f.root.addNegativeCacheEntry(fmt.Sprintf("missing-%d", i))
	}
	assert.LessOrEqual(t, len(f.root.negativeCache), maxNegativeCacheEntries)
}

func TestNodesMemoryPercentsValidation(t *testing.T) {
	assert.Nil(t, validateNodesMemoryPercents(EvictNodesMemoryPercent, RefuseNodesMemoryPercent))
	assert.Nil(t, validateNodesMemoryPercents(65, 85))
	assert.Nil(t, validateNodesMemoryPercents(1, 100))
	assert.NotNil(t, validateNodesMemoryPercents(0, 85))
	assert.NotNil(t, validateNodesMemoryPercents(85, 85))
	assert.NotNil(t, validateNodesMemoryPercents(90, 85))
	assert.NotNil(t, validateNodesMemoryPercents(65, 101))
}

func TestCgroupMemoryLimit(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		assert.Nil(t, os.WriteFile(path, []byte(content), 0644))
		return path
	}
	missing := filepath.Join(dir, "missing")

	limit, ok := cgroupMemoryLimit(write("v2", "1073741824\n"))
	assert.True(t, ok)
	assert.Equal(t, uint64(1073741824), limit)

	_, ok = cgroupMemoryLimit(write("v2max", "max\n"))
	assert.False(t, ok)

	limit, ok = cgroupMemoryLimit(missing, write("v1", "536870912\n"))
	assert.True(t, ok)
	assert.Equal(t, uint64(536870912), limit)

	_, ok = cgroupMemoryLimit(missing, write("v1unlimited", "9223372036854771712\n"))
	assert.False(t, ok)
}
