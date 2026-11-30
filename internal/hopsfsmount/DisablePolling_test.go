// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"

	"bazil.org/fuse"
	"bazil.org/fuse/fs"
	"bazil.org/fuse/fs/fstestutil"
)

// gcPollRoot serves one gcPollFile under every name.
type gcPollRoot struct{ file *gcPollFile }

func (r gcPollRoot) Root() (fs.Node, error) { return r, nil }

func (gcPollRoot) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Mode = os.ModeDir | 0755
	return nil
}

func (r gcPollRoot) Lookup(ctx context.Context, name string) (fs.Node, error) {
	return r.file, nil
}

// gcPollFile implements no Open, so the server uses the node as its handle
// and hands it the POLL.
type gcPollFile struct{ polls atomic.Int32 }

func (*gcPollFile) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Mode = 0644
	return nil
}

// Poll forces the GC that, by chance, deadlocked the suite: a POLL sent from a
// syscall the runtime does not track hangs here every time.
func (f *gcPollFile) Poll(ctx context.Context, req *fuse.PollRequest, resp *fuse.PollResponse) error {
	f.polls.Add(1)
	runtime.GC()
	return syscall.ENOSYS
}

func TestDisablePollingSurvivesGCInPoll(t *testing.T) {
	file := &gcPollFile{}
	mnt, err := fstestutil.MountedT(t, gcPollRoot{file}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mnt.Close()

	disablePolling(mnt.Dir)
	if n := file.polls.Load(); n != 1 {
		t.Fatalf("disablePolling sent %d POLLs, want 1", n)
	}

	// os.Open polls through the netpoller; the kernel must answer it from the
	// ENOSYS it recorded without asking the mount again.
	f, err := os.Open(filepath.Join(mnt.Dir, "after_disable_polling"))
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if n := file.polls.Load(); n != 1 {
		t.Fatalf("%d POLLs after disablePolling and an os.Open, want 1", n)
	}
}
