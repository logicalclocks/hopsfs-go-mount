// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

type nodeState int32

const (
	// nodeNew: made by a lookup, mkdir or create and on its way to the kernel.
	nodeNew nodeState = iota
	// nodeUnreferenced: made by a directory listing. The kernel has no ID for
	// it, so the mount may drop it at any time.
	nodeUnreferenced
	// nodeReferenced: the kernel holds an ID for it. Only the kernel's FORGET
	// ends this state.
	nodeReferenced
	// nodeDead: never handed to the kernel again. Whoever finds it in a
	// children map treats the name as absent.
	nodeDead
)

const (
	// How often the worker runs a pass, and how often it measures memory
	// pressure. A pass that takes longer delays the next one; passes do not
	// overlap. Pressure is measured on a goroutine of its own, since a pass
	// can wait on the kernel for seconds.
	passInterval = 500 * time.Millisecond

	// Files the kernel is asked to drop per pass under memory pressure. The
	// kernel takes the directory's lock for each one, so a pass can take
	// several seconds when the directory is being walked. It answers each
	// with a FORGET request, and a burst of those takes memory itself.
	fileEvictionBatch = 2000

	// The live heap is only measured by a collection, and nothing triggers one
	// while the mount is idle or refusing work. Under pressure the worker runs
	// one every 10 measurements (5 seconds), and every 2 (one second) while it
	// refuses new nodes.
	collectEveryMeasurements         = 10
	collectEveryMeasurementsRefusing = 2

	// One statistics line per minute.
	statsEveryPasses = 120
)

// trackedNode is the tracker's view of one node. It is embedded in FileINode
// and baseDirNode.
type trackedNode struct {
	// Written with nodeTracker.mu held, read without it.
	state atomic.Int32

	// The remaining fields are guarded by nodeTracker.mu once the node is
	// reachable from a children map.
	owner      fs.Node
	parent     *baseDirNode // nil for the mount root
	name       string
	list       *nodeList
	prev, next *trackedNode
	expires    time.Time // unreferenced nodes: when the worker drops them
}

func (tn *trackedNode) init(owner fs.Node, parent Pather, name string) {
	tn.owner = owner
	tn.parent = baseOf(parent)
	tn.name = name
}

func (tn *trackedNode) is(state nodeState) bool {
	return nodeState(tn.state.Load()) == state
}

func baseOf(p Pather) *baseDirNode {
	switch dir := p.(type) {
	case *DirINode:
		return &dir.baseDirNode
	case *VirtualDirINode:
		return &dir.baseDirNode
	}
	return nil
}

func trackedOf(node fs.Node) *trackedNode {
	switch n := node.(type) {
	case *FileINode:
		return &n.trackedNode
	case *DirINode:
		return &n.trackedNode
	case *VirtualDirINode:
		return &n.trackedNode
	}
	return nil
}

func nodeIsDead(node fs.Node) bool {
	tn := trackedOf(node)
	return tn != nil && tn.is(nodeDead)
}

// nodeList is a doubly linked list through trackedNode.prev and next.
type nodeList struct {
	head, tail *trackedNode
	len        int
}

func (l *nodeList) pushBack(tn *trackedNode) {
	tn.list = l
	tn.prev = l.tail
	tn.next = nil
	if l.tail != nil {
		l.tail.next = tn
	} else {
		l.head = tn
	}
	l.tail = tn
	l.len++
}

func (l *nodeList) remove(tn *trackedNode) {
	if tn.prev != nil {
		tn.prev.next = tn.next
	} else {
		l.head = tn.next
	}
	if tn.next != nil {
		tn.next.prev = tn.prev
	} else {
		l.tail = tn.prev
	}
	tn.list, tn.prev, tn.next = nil, nil, nil
	l.len--
}

type trackerStats struct {
	refused       atomic.Int64 // dead nodes refused to the kernel
	forgotten     atomic.Int64
	fileEvictions atomic.Int64
	outOfMemory   atomic.Int64 // requests answered with ENOMEM
}

// nodeTracker follows which nodes the kernel holds and removes the others.
// Under memory pressure it drops the nodes the kernel does not hold and asks
// the kernel to give up files, never directories: dropping a directory's entry
// makes getcwd fail for a process whose working directory it is.
//
// mu is a leaf lock: nothing else is locked and no call into the FUSE server
// is made while it is held. Register and Unregister take it with the server's
// node table locked.
type nodeTracker struct {
	clock           Clock
	maxUnreferenced int
	evictPercent    uint64 // of heapLimit: above it files are evicted
	refusePercent   uint64 // of heapLimit: above it new nodes are refused
	heapLive        func() uint64
	heapLimit       func() uint64 // 0: no limit, so no eviction and no refusal
	collect         func()
	invalidate      func(parent fs.Node, name string) error

	mu           sync.Mutex
	unreferenced nodeList // oldest first, which is also expiry order
	files        nodeList // referenced files, oldest first
	dirs         int      // referenced directories
	dead         []*trackedNode

	// Written by measurePressure only.
	evicting     atomic.Bool
	refusing     atomic.Bool
	measurements int

	stats trackerStats
}

func newNodeTracker(clock Clock) *nodeTracker {
	return &nodeTracker{
		clock:           clock,
		maxUnreferenced: MaxUnreferencedNodes,
		evictPercent:    uint64(EvictNodesMemoryPercent),
		refusePercent:   uint64(RefuseNodesMemoryPercent),
		heapLive:        heapLiveBytes,
		heapLimit:       softMemoryLimit,
		collect:         runtime.GC,
	}
}

// heapLiveBytes is the heap that survived the last garbage collection, so
// garbage and data that lives for one request do not count as pressure.
func heapLiveBytes() uint64 {
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample[0].Value.Uint64()
}

func softMemoryLimit() uint64 {
	limit := debug.SetMemoryLimit(-1)
	if limit <= 0 || limit == math.MaxInt64 {
		return 0
	}
	return uint64(limit)
}

// listingFull reports whether addListed would refuse a node, so a listing
// need not construct one first.
func (t *nodeTracker) listingFull() bool {
	if t.evicting.Load() {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.unreferenced.len >= t.maxUnreferenced
}

// addListed puts a node made by a listing on the unreferenced list. It returns
// false, leaving the node untouched, when the list is full or memory is under
// pressure.
func (t *nodeTracker) addListed(tn *trackedNode, expires time.Time) bool {
	if t.evicting.Load() {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.unreferenced.len >= t.maxUnreferenced {
		return false
	}
	tn.state.Store(int32(nodeUnreferenced))
	tn.expires = expires
	t.unreferenced.pushBack(tn)
	return true
}

// retire marks a node that was taken out of its parent's map as dead, unless
// the kernel holds it: then its FORGET does that.
func (t *nodeTracker) retire(tn *trackedNode) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tn.is(nodeReferenced) {
		return
	}
	if tn.list != nil {
		tn.list.remove(tn)
	}
	tn.state.Store(int32(nodeDead))
}

func (t *nodeTracker) register(tn *trackedNode, isDir bool) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch nodeState(tn.state.Load()) {
	case nodeDead:
		t.stats.refused.Add(1)
		return false
	case nodeUnreferenced:
		t.unreferenced.remove(tn)
	}
	tn.state.Store(int32(nodeReferenced))
	if isDir {
		t.dirs++
	} else {
		t.files.pushBack(tn)
	}
	return true
}

func (t *nodeTracker) unregister(tn *trackedNode, isDir bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if isDir {
		t.dirs--
	} else if tn.list != nil {
		tn.list.remove(tn)
	}
	tn.state.Store(int32(nodeDead))
	t.dead = append(t.dead, tn)
	t.stats.forgotten.Add(1)
}

func (t *nodeTracker) moved(tn *trackedNode, parent *baseDirNode, name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tn.parent = parent
	tn.name = name
}

// refusesNewNodes reports whether a request that would create a node has to
// fail with ENOMEM. It stays true until the live heap is back below the
// eviction mark.
func (t *nodeTracker) refusesNewNodes() bool {
	if !t.refusing.Load() {
		return false
	}
	t.stats.outOfMemory.Add(1)
	return true
}

type detachment struct {
	parent *baseDirNode
	name   string
	node   fs.Node
}

type eviction struct {
	parent *baseDirNode
	name   string
	file   *FileINode
}

// pass does one round of the worker's jobs: drop expired unreferenced nodes,
// detach dead nodes from their parents, and under memory pressure drop every
// unreferenced node, which takes no kernel call, and ask the kernel to give
// files up.
func (t *nodeTracker) pass(now time.Time) {
	evicting := t.evicting.Load()
	t.mu.Lock()
	for tn := t.unreferenced.head; tn != nil && (evicting || now.After(tn.expires)); tn = t.unreferenced.head {
		t.unreferenced.remove(tn)
		tn.state.Store(int32(nodeDead))
		t.dead = append(t.dead, tn)
	}
	detachments := make([]detachment, 0, len(t.dead))
	for _, tn := range t.dead {
		if tn.parent != nil {
			detachments = append(detachments, detachment{tn.parent, tn.name, tn.owner})
		}
	}
	t.dead = nil
	t.mu.Unlock()

	for _, d := range detachments {
		d.parent.removeChildIfSame(d.name, d.node)
	}

	if evicting {
		t.evictOldestFiles()
	}
}

// measurePressure sets evicting and refusing from the live heap. A refusal
// percent of 100 turns refusal off: the limit is soft, so the live heap can
// pass it. Called without mu: a collection can take long, and Register waits on mu with the
// FUSE server's node table locked.
func (t *nodeTracker) measurePressure() {
	limit := t.heapLimit()
	if limit == 0 {
		return
	}
	every := collectEveryMeasurements
	if t.refusing.Load() {
		every = collectEveryMeasurementsRefusing
	}
	t.measurements++
	if t.evicting.Load() && t.measurements%every == 0 {
		t.collect()
	}
	live := t.heapLive()
	t.evicting.Store(live > limit/100*t.evictPercent)
	if !t.evicting.Load() {
		if t.refusing.Swap(false) {
			logger.Warn("Memory is back below the eviction mark, new files and directories are accepted again", nil)
		}
	} else if t.refusePercent < 100 && live > limit/100*t.refusePercent && !t.refusing.Swap(true) {
		logger.Warn(fmt.Sprintf("Live heap %d of limit %d: requests for new files and directories fail with ENOMEM until files the kernel holds are released", live, limit), nil)
	}
}

func (t *nodeTracker) evictOldestFiles() {
	if t.invalidate == nil {
		return
	}
	t.mu.Lock()
	n := min(fileEvictionBatch, t.files.len)
	evictions := make([]eviction, 0, n)
	for i := 0; i < n; i++ {
		tn := t.files.head
		t.files.remove(tn)
		t.files.pushBack(tn)
		evictions = append(evictions, eviction{tn.parent, tn.name, tn.owner.(*FileINode)})
	}
	t.mu.Unlock()

	for _, e := range evictions {
		// The kernel drops the name whatever it refers to by now, so a file
		// that was renamed or replaced meanwhile is left alone.
		if e.file.inUse() || !e.parent.hasChild(e.name, e.file) {
			continue
		}
		t.stats.fileEvictions.Add(1)
		err := t.invalidate(e.parent.owner, e.name)
		if err != nil && err != fuse.ErrNotCached {
			logger.Debug("Kernel did not drop the entry", logger.Fields{Operation: Forget, Path: e.name, Error: err})
		}
	}
}

// start runs the worker for the life of the process. invalidate asks the
// kernel to drop the entry name of the directory node parent.
func (t *nodeTracker) start(invalidate func(parent fs.Node, name string) error) {
	t.invalidate = invalidate
	go func() {
		for range time.Tick(passInterval) {
			t.measurePressure()
		}
	}()
	go func() {
		passes := 0
		for range time.Tick(passInterval) {
			t.pass(t.clock.Now())
			passes++
			if passes%statsEveryPasses == 0 {
				t.logStats()
			}
		}
	}()
}

func (t *nodeTracker) logStats() {
	t.mu.Lock()
	unreferenced, files, dirs := t.unreferenced.len, t.files.len, t.dirs
	t.mu.Unlock()
	s := &t.stats
	logger.Info(fmt.Sprintf("Nodes: unreferenced=%d files=%d dirs=%d heapLive=%d heapLimit=%d evicting=%v refusing=%v "+
		"refused=%d forgotten=%d fileEvictions=%d outOfMemory=%d",
		unreferenced, files, dirs, t.heapLive(), t.heapLimit(), t.evicting.Load(), t.refusing.Load(),
		s.refused.Load(), s.forgotten.Load(), s.fileEvictions.Load(), s.outOfMemory.Load()), nil)
}
