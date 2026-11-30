// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"fmt"
	"math"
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
	// Eviction starts when the live heap passes the first share of the Go soft
	// memory limit and continues until it is below the second.
	evictStartPercent = 80
	evictStopPercent  = 60

	// Files the kernel is asked to drop per pass when no directory is cold.
	fileEvictionBatch = 1000

	// A subtree eviction is followed by one FORGET per node below it. While
	// more than this many arrived since the last pass the kernel is still
	// working through one, and its effect on memory is not visible yet.
	forgetsInFlight = 1000
)

// trackedNode is the tracker's view of one node. It is embedded in FileINode
// and baseDirNode.
type trackedNode struct {
	// Written with nodeTracker.mu held, read without it.
	state atomic.Int32

	// Unix second of the last touch of a directory, to limit touches to one
	// per second without taking nodeTracker.mu.
	touched atomic.Int64

	// The remaining fields are guarded by nodeTracker.mu once the node is
	// reachable from a children map.
	owner      fs.Node
	parent     *baseDirNode // nil for the mount root
	name       string
	list       *nodeList
	prev, next *trackedNode
	expires    time.Time // unreferenced nodes: when the worker drops them
	lastUsed   time.Time // directories: last request in it or below it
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
	listed         atomic.Int64 // nodes created from listings
	listedUsed     atomic.Int64 // of those, looked up before they expired
	listedExpired  atomic.Int64
	listedSkipped  atomic.Int64 // listed entries that got no node: cap reached
	refused        atomic.Int64 // dead nodes refused to the kernel
	forgotten      atomic.Int64
	dirEvictions   atomic.Int64
	fileEvictions  atomic.Int64
	evictionPasses atomic.Int64
}

// nodeTracker follows which nodes the kernel holds and removes the others.
//
// mu is a leaf lock: nothing else is locked and no call into the FUSE server
// is made while it is held. Register and Unregister take it with the server's
// node table locked.
type nodeTracker struct {
	clock           Clock
	maxUnreferenced int
	dirGrace        time.Duration // 0: directories are never evicted
	heapLive        func() uint64
	heapLimit       func() uint64 // 0: no limit, so no eviction
	invalidate      func(parent fs.Node, name string) error

	mu            sync.Mutex
	unreferenced  nodeList // oldest first, which is also expiry order
	files         nodeList // referenced files, oldest first
	dirs          nodeList // referenced directories, least recently used first
	dead          []*trackedNode
	evicting      bool
	lastForgotten int64

	stats trackerStats
}

func newNodeTracker(clock Clock) *nodeTracker {
	return &nodeTracker{
		clock:           clock,
		maxUnreferenced: MaxUnreferencedNodes,
		dirGrace:        time.Duration(DirEvictionGraceSecs) * time.Second,
		heapLive:        heapLiveBytes,
		heapLimit:       softMemoryLimit,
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

// addListed puts a node made by a listing on the unreferenced list. It returns
// false, leaving the node untouched, when the list is full.
func (t *nodeTracker) addListed(tn *trackedNode, expires time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.unreferenced.len >= t.maxUnreferenced {
		t.stats.listedSkipped.Add(1)
		return false
	}
	tn.state.Store(int32(nodeUnreferenced))
	tn.expires = expires
	t.unreferenced.pushBack(tn)
	t.stats.listed.Add(1)
	return true
}

// relisted gives an unreferenced node the lifetime of the listing that just
// saw it again.
func (t *nodeTracker) relisted(tn *trackedNode, expires time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tn.is(nodeUnreferenced) {
		t.unreferenced.remove(tn)
		tn.expires = expires
		t.unreferenced.pushBack(tn)
	}
}

// claim takes an unreferenced node off its list because a request is about to
// hand it to the kernel, so the worker cannot drop it in between.
func (t *nodeTracker) claim(tn *trackedNode) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tn.is(nodeUnreferenced) {
		t.unreferenced.remove(tn)
		tn.state.Store(int32(nodeNew))
	}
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
		t.stats.listedUsed.Add(1)
	}
	tn.state.Store(int32(nodeReferenced))
	if !isDir {
		t.files.pushBack(tn)
	} else if t.dirGrace > 0 {
		tn.lastUsed = t.clock.Now()
		t.dirs.pushBack(tn)
	}
	return true
}

func (t *nodeTracker) unregister(tn *trackedNode) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tn.list != nil {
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

// touch records a request in dir. It also refreshes every ancestor, stopping
// at the first one already touched this second, so a directory is never
// colder than anything below it.
func (t *nodeTracker) touch(dir *baseDirNode) {
	if t.dirGrace <= 0 || dir == nil {
		return
	}
	now := t.clock.Now()
	second := now.Unix()
	if dir.touched.Swap(second) == second {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		if dir.list == &t.dirs {
			t.dirs.remove(&dir.trackedNode)
			t.dirs.pushBack(&dir.trackedNode)
		}
		dir.lastUsed = now
		dir = dir.parent
		if dir == nil || dir.touched.Swap(second) == second {
			return
		}
	}
}

type detachment struct {
	parent *baseDirNode
	name   string
	node   fs.Node
}

type eviction struct {
	parent *baseDirNode
	name   string
	file   *FileINode // nil when a directory is evicted
}

// pass does one round of the worker's jobs: drop expired unreferenced nodes,
// detach dead nodes from their parents, and under memory pressure ask the
// kernel to give nodes up.
func (t *nodeTracker) pass(now time.Time) {
	t.mu.Lock()
	for tn := t.unreferenced.head; tn != nil && now.After(tn.expires); tn = t.unreferenced.head {
		t.unreferenced.remove(tn)
		tn.state.Store(int32(nodeDead))
		t.dead = append(t.dead, tn)
		t.stats.listedExpired.Add(1)
	}
	detachments := make([]detachment, 0, len(t.dead))
	for _, tn := range t.dead {
		if tn.parent != nil {
			detachments = append(detachments, detachment{tn.parent, tn.name, tn.owner})
		}
	}
	t.dead = nil
	evictions := t.chooseEvictions(now)
	t.mu.Unlock()

	for _, d := range detachments {
		d.parent.removeChildIfSame(d.name, d.node)
	}
	for _, e := range evictions {
		t.evict(e)
	}
}

// chooseEvictions returns what the kernel should be asked to drop in this
// pass: the largest subtree that is cold as a whole, or else a batch of the
// oldest files. Called with mu held.
func (t *nodeTracker) chooseEvictions(now time.Time) []eviction {
	forgotten := t.stats.forgotten.Load()
	arrived := forgotten - t.lastForgotten
	t.lastForgotten = forgotten

	limit := t.heapLimit()
	if limit == 0 || t.invalidate == nil {
		return nil
	}
	live := t.heapLive()
	if live > limit/100*evictStartPercent {
		t.evicting = true
	} else if live < limit/100*evictStopPercent {
		t.evicting = false
	}
	if !t.evicting || arrived > forgetsInFlight {
		return nil
	}
	t.stats.evictionPasses.Add(1)

	if victim := t.dirs.head; victim != nil && now.Sub(victim.lastUsed) >= t.dirGrace {
		for {
			p := victim.parent
			// p.parent == nil: p is the mount root, which is never evicted.
			if p == nil || p.parent == nil || p.list != &t.dirs || now.Sub(p.lastUsed) < t.dirGrace {
				break
			}
			victim = &p.trackedNode
		}
		// Not chosen again until another grace period has passed, in case the
		// kernel keeps the directory because something uses it.
		t.dirs.remove(victim)
		victim.lastUsed = now
		t.dirs.pushBack(victim)
		return []eviction{{parent: victim.parent, name: victim.name}}
	}

	n := min(fileEvictionBatch, t.files.len)
	evictions := make([]eviction, 0, n)
	for i := 0; i < n; i++ {
		tn := t.files.head
		t.files.remove(tn)
		t.files.pushBack(tn)
		evictions = append(evictions, eviction{parent: tn.parent, name: tn.name, file: tn.owner.(*FileINode)})
	}
	return evictions
}

func (t *nodeTracker) evict(e eviction) {
	if e.file != nil {
		// The kernel drops the name whatever it refers to by now, so a file
		// that was renamed or replaced meanwhile is left alone.
		if e.file.countActiveHandles() > 0 || !e.parent.hasChild(e.name, e.file) {
			return
		}
		t.stats.fileEvictions.Add(1)
	} else {
		t.stats.dirEvictions.Add(1)
	}
	err := t.invalidate(e.parent.owner, e.name)
	if err != nil && err != fuse.ErrNotCached {
		logger.Debug("Kernel did not drop the entry", logger.Fields{Operation: Forget, Path: e.name, Error: err})
	}
}

// start runs the worker for the life of the process. invalidate asks the
// kernel to drop the entry name of the directory node parent.
func (t *nodeTracker) start(invalidate func(parent fs.Node, name string) error) {
	t.mu.Lock()
	t.invalidate = invalidate
	t.mu.Unlock()
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for passes := 1; ; passes++ {
			<-ticker.C
			t.pass(t.clock.Now())
			if passes%60 == 0 {
				t.logStats()
			}
		}
	}()
}

func (t *nodeTracker) logStats() {
	t.mu.Lock()
	unreferenced, files, dirs := t.unreferenced.len, t.files.len, t.dirs.len
	evicting := t.evicting
	t.mu.Unlock()
	s := &t.stats
	logger.Info(fmt.Sprintf("Nodes: unreferenced=%d files=%d dirs=%d heapLive=%d heapLimit=%d evicting=%v "+
		"listed=%d listedUsed=%d listedExpired=%d listedSkipped=%d refused=%d forgotten=%d "+
		"evictionPasses=%d dirEvictions=%d fileEvictions=%d",
		unreferenced, files, dirs, t.heapLive(), t.heapLimit(), evicting,
		s.listed.Load(), s.listedUsed.Load(), s.listedExpired.Load(), s.listedSkipped.Load(), s.refused.Load(), s.forgotten.Load(),
		s.evictionPasses.Load(), s.dirEvictions.Load(), s.fileEvictions.Load()), nil)
}
