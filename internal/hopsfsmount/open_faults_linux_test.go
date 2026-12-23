// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

// A file is renamed, deleted or saved again at one point inside a close, an open or a rename of it,
// against a real HopsFS (NAMENODE_ADDRESS, HOPSFS_TEST_DIR).

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// uploadHooks runs each hook once, right before the mount's next call of that kind reaches HopsFS.
type uploadHooks struct {
	HdfsAccessor
	beforeRemove, beforeCreate, beforeComplete atomic.Pointer[func()]
	afterRemove                                atomic.Pointer[func()] // HopsFS has deleted the file, and the mount does not know it yet
	creates                                    atomic.Int32
}

func runOnce(hook *atomic.Pointer[func()]) {
	if h := hook.Swap(nil); h != nil {
		(*h)()
	}
}

func (u *uploadHooks) Remove(p string) error {
	runOnce(&u.beforeRemove)
	err := u.HdfsAccessor.Remove(p)
	if err == nil {
		runOnce(&u.afterRemove)
	}
	return err
}

func (u *uploadHooks) CreateFileWithGroup(p string, mode os.FileMode, overwrite bool, group string) (HdfsWriter, error) {
	runOnce(&u.beforeCreate)
	u.creates.Add(1)
	w, err := u.HdfsAccessor.CreateFileWithGroup(p, mode, overwrite, group)
	if err != nil {
		return nil, err
	}
	return &hookedWriter{HdfsWriter: w, hooks: u}, nil
}

type hookedWriter struct {
	HdfsWriter
	hooks *uploadHooks
}

func (w *hookedWriter) Close() error {
	runOnce(&w.hooks.beforeComplete)
	return w.HdfsWriter.Close()
}

func (e *nodeEnv) uploadHooks() *uploadHooks {
	u := &uploadHooks{HdfsAccessor: e.acc.HdfsAccessor}
	e.acc.HdfsAccessor = u
	return u
}

func (e *nodeEnv) create(name string) *FileHandle {
	_, h, err := e.root.Create(ctx, &fuse.CreateRequest{Name: name, Flags: fuse.OpenReadWrite | fuse.OpenCreate, Mode: 0644}, &fuse.CreateResponse{})
	require.NoError(e.t, err)
	return h.(*FileHandle)
}

func (e *nodeEnv) names() []string {
	infos, err := e.ext.ReadDir(e.dir)
	require.NoError(e.t, err)
	out := []string{}
	for _, fi := range infos {
		out = append(out, fi.Name())
	}
	return out
}

// A program makes a log and keeps it open. The log is rotated, and the next one is made and kept open
// too. The close of the first log ends the first one, not the file that has its old name now.
func TestTheCloseOfARotatedLogKeepsBothLogs(t *testing.T) {
	for _, size := range []int{4096, 200 * 1024} {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			withPageCache(t, func(t *testing.T, e *openEnv) {
				first, second := strings.Repeat("1", size), strings.Repeat("2", size)
				newLog := func(content string) *os.File {
					f, err := os.OpenFile(e.local("log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
					require.NoError(t, err)
					_, err = f.WriteString(content)
					require.NoError(t, err)
					return f
				}
				a := newLog(first)
				defer a.Close()
				require.NoError(t, os.Rename(e.local("log"), e.local("log.1")))
				b := newLog(second)
				defer b.Close()
				require.NoError(t, a.Close())
				same(t, first, e.readRemote("log.1"), "log.1 on HopsFS after its close")
				require.NoError(t, b.Close())
				same(t, first, e.readRemote("log.1"), "log.1 on HopsFS")
				same(t, second, e.readRemote("log"), "log on HopsFS")
			})
		})
	}
}

// The last call of a close reaches HopsFS after the file was deleted and another one was made there.
func TestALateCloseDoesNotFillTheNextFile(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		hooks := e.uploadHooks()
		h := e.create("f")
		require.NoError(e.t, e.write(h, strings.Repeat("o", size)))
		var next *FileHandle
		hook := func() { // the delete waits for the close first, and then goes on
			require.NoError(e.t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
			next = e.create("f")
		}
		hooks.beforeComplete.Store(&hook)
		assert.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}), "the close of a deleted file")
		require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
		fi, err := e.ext.Stat(path.Join(e.dir, "f"))
		require.NoError(e.t, err)
		assert.Zero(e.t, fi.Size(), "the next file, which nobody has written yet")
		e.close(next)
		assert.Empty(e.t, e.onHopsFS("f"))
	})
}

// Another client renames the file while a program here writes it, and makes one of the same size under
// its name. The mount takes neither the status of that file for its own nor its name for a time that the
// program set: a later read here gets the other client's bytes.
func TestAnUploadIsNotTakenForAnotherClientsFile(t *testing.T) {
	for _, timeSet := range []bool{false, true} {
		t.Run(fmt.Sprintf("timeSet=%v", timeSet), func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				ours, theirs := strings.Repeat("1", size), strings.Repeat("2", size)
				h := e.create("state")
				require.NoError(e.t, e.write(h, ours))
				if timeSet {
					set := &fuse.SetattrRequest{Valid: fuse.SetattrMtime, Mtime: time.Unix(1e9, 0)}
					require.NoError(e.t, h.File.Setattr(ctx, set, &fuse.SetattrResponse{}))
				}
				require.NoError(e.t, e.ext.Rename(path.Join(e.dir, "state"), path.Join(e.dir, "state.1")))
				e.put("state", theirs)
				before, err := e.ext.Stat(path.Join(e.dir, "state"))
				require.NoError(e.t, err)
				e.close(h)
				same(e.t, ours, e.onHopsFS("state.1"), "state.1 on HopsFS")
				after, err := e.ext.Stat(path.Join(e.dir, "state"))
				require.NoError(e.t, err)
				assert.Equal(e.t, before.ModTime(), after.ModTime(), "the time of the other client's file")
				r, err := e.open(e.lookup("state"), fuse.OpenReadOnly)
				require.NoError(e.t, err)
				same(e.t, theirs, e.read(r, size), "a read of state here")
				e.close(r)
			})
		})
	}
}

// A rename of a file whose close is uploading. mount is where the mount is in the close when HopsFS
// gets the rename. patience is how long the upload stands still for it there: a rename waits 5 s.
func TestARenameDuringACloseMovesTheNewBytes(t *testing.T) {
	for _, c := range []struct {
		at       string
		patience time.Duration
	}{{"before the upload", 4 * time.Second}, {"before its end", 4 * time.Second}, {"before its end", 7 * time.Second}} {
		t.Run(fmt.Sprintf("%s, %v", c.at, c.patience), func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				hooks := e.uploadHooks()
				changed := strings.Repeat("n", size)
				e.put("f", strings.Repeat("o", size))
				h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
				require.NoError(e.t, err)
				require.NoError(e.t, e.write(h, changed))

				onHopsFS, closed, renamed := make(chan bool), make(chan bool), make(chan error, 1)
				after := func() { // HopsFS has renamed the file and the mount does not know it yet
					close(onHopsFS)
					select {
					case <-closed:
					case <-time.After(3 * time.Second):
					}
				}
				e.acc.afterRename.Store(&after)
				hook := func() {
					go func() {
						renamed <- e.root.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "g"}, e.root)
					}()
					select {
					case <-onHopsFS:
					case <-time.After(c.patience):
					}
				}
				if c.at == "before the upload" {
					hooks.beforeRemove.Store(&hook)
					hooks.beforeCreate.Store(&hook)
				} else {
					hooks.beforeComplete.Store(&hook)
				}
				assert.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}))
				close(closed)
				require.NoError(e.t, <-renamed)
				require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
				assert.Equal(e.t, []string{"g"}, e.names())
				same(e.t, changed, e.onHopsFS("g"), "g on HopsFS")
			})
		})
	}
}

// answerCutter passes a client's connection on to the namenode. Set to n, it cuts the connection when
// the nth answer from then on comes: the namenode has run the call, and the client never hears of it.
type answerCutter struct {
	net.Listener
	answers atomic.Int32
	cuts    atomic.Int32
}

func newAnswerCutter(t *testing.T) *answerCutter {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	c := &answerCutter{Listener: l}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			go c.serve(client)
		}
	}()
	return c
}

func (c *answerCutter) serve(client net.Conn) {
	defer client.Close()
	namenode, err := net.Dial("tcp", testNameNodeAddress())
	if err != nil {
		return
	}
	defer namenode.Close()
	go func() {
		io.Copy(namenode, client)
		namenode.Close()
	}()
	b := make([]byte, 1<<16)
	for {
		n, err := namenode.Read(b)
		if n > 0 && c.answers.Load() > 0 && c.answers.Add(-1) == 0 {
			c.cuts.Add(1)
			return
		}
		if _, werr := client.Write(b[:n]); err != nil || werr != nil {
			return
		}
	}
}

// throughCutter has the mount reach the namenode as in a pod, with its retries, through the cutter.
func (e *nodeEnv) throughCutter() *answerCutter {
	c := newAnswerCutter(e.t)
	tls, err := testTLSEnabled()
	require.NoError(e.t, err)
	acc, err := NewHdfsAccessor(c.Addr().String(), WallClock{}, TLSConfig{TLS: tls, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	require.NoError(e.t, err)
	require.NoError(e.t, acc.EnsureConnected())
	e.t.Cleanup(func() { acc.Close() })
	e.acc.HdfsAccessor = NewFaultTolerantHdfsAccessor(acc, NewDefaultRetryPolicy(WallClock{}))
	return c
}

// A program holds a changed file open, and another one saves over it or deletes it. HopsFS makes the
// change and the connection breaks before its answer. The first program's close brings nothing back.
func TestAChangeWhoseAnswerIsLostStays(t *testing.T) {
	for _, change := range []string{"rename", "delete"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				saved := strings.Repeat("s", size)
				cutter := e.throughCutter()
				e.put("f", strings.Repeat("o", size))
				e.put("f.tmp", saved)
				h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
				require.NoError(e.t, err)
				require.NoError(e.t, e.write(h, "OLD"))
				e.lookup("f.tmp")

				if change == "rename" {
					cutter.answers.Store(1)
					err = e.root.Rename(ctx, &fuse.RenameRequest{OldName: "f.tmp", NewName: "f"}, e.root)
					assert.NoError(e.t, err)
					require.Equal(e.t, []string{"f"}, e.names(), "HopsFS has renamed the file")
				} else {
					cutter.answers.Store(2) // the client asks for the file first
					e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
					require.Equal(e.t, []string{"f.tmp"}, e.names(), "HopsFS has deleted the file")
				}
				require.EqualValues(e.t, 1, cutter.cuts.Load(), "answers lost")

				e.close(h)
				if change == "rename" {
					assert.Equal(e.t, []string{"f"}, e.names())
					same(e.t, saved, e.onHopsFS("f"), "f on HopsFS")
				} else {
					assert.Equal(e.t, []string{"f.tmp"}, e.names())
				}
			})
		})
	}
}

// HopsFS refuses a rename because its source is gone. The open file under the target name is still
// that file, and the program's change to it lands.
func TestARefusedRenameLeavesTheOpenTarget(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		e.put("f.tmp", "never saved")
		h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(h, "NEW"))
		e.lookup("f.tmp")
		require.NoError(e.t, e.ext.Remove(path.Join(e.dir, "f.tmp")))
		err = e.root.Rename(ctx, &fuse.RenameRequest{OldName: "f.tmp", NewName: "f"}, e.root)
		assert.Equal(e.t, syscall.ENOENT, err)
		e.close(h)
		same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// A program keeps a file open for reading. Another client saves it, or appends to it in place. A
// program that opens the file after that reads what is there now, once attributes are too old.
func TestAnOpenBesideAnOpenFileReadsTheNewVersion(t *testing.T) {
	for name, with := range map[string]func(*testing.T, func(*testing.T, *openEnv)){"stagingCache": withPageCache, "remote": withPageCacheOnly} {
		for _, change := range []string{"saved", "appended"} {
			t.Run(name+" "+change, func(t *testing.T) {
				setForTest(t, &CacheAttrsTimeDuration, time.Second)
				with(t, func(t *testing.T, e *openEnv) {
					old := strings.Repeat("row 0\n", 100)
					e.saveRemote("log", old)
					held, err := os.Open(e.local("log"))
					require.NoError(t, err)
					defer held.Close()
					_, err = io.Copy(io.Discard, held)
					require.NoError(t, err)
					if change == "saved" {
						e.saveRemote("log", old+"row 1\n")
					} else {
						w, err := e.ext.Append(e.remote("log"))
						require.NoError(t, err)
						_, err = io.WriteString(w, "row 1\n")
						require.NoError(t, err)
						require.NoError(t, w.Close())
					}
					time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond)
					same(t, old+"row 1\n", e.readOnly("log"), "the first open after that reads")
				})
			})
		}
	}
}

// A save through the mount never takes the name away: another client that looks for the file in the
// middle of it finds one.
func TestASaveKeepsTheNameOnHopsFS(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		hooks := e.uploadHooks()
		e.put("f", strings.Repeat("o", size))
		h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(h, "NEW"))
		looked := false
		hook := func() {
			looked = true
			_, err := e.ext.Stat(path.Join(e.dir, "f"))
			assert.NoError(e.t, err, "f right before the mount makes it again")
		}
		hooks.beforeCreate.Store(&hook)
		e.close(h)
		require.True(e.t, looked)
		same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// The owner takes write access off a file that is open for writing. The close still lands.
func TestTheCloseOfAFileMadeReadOnlyLands(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(h, "NEW"))
		require.NoError(e.t, e.ext.Chmod(path.Join(e.dir, "f"), 0444))
		e.close(h)
		same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// A program maps a file for shared writing, closes it and writes through the map. The kernel sends
// those bytes after the close. The program is a process of its own: a page that this one waits for would
// stop the mount too, which it serves.
func TestAWriteThroughAMapAfterTheCloseLands(t *testing.T) {
	const mapped = "HOPSFS_TEST_MAPPED_FILE"
	if name := os.Getenv(mapped); name != "" {
		fd, err := syscall.Open(name, syscall.O_RDWR, 0)
		require.NoError(t, err)
		m, err := syscall.Mmap(fd, 0, 8192, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		require.NoError(t, err)
		require.NoError(t, syscall.Close(fd))
		copy(m[4096:], "NEW")
		require.NoError(t, syscall.Munmap(m))
		return
	}
	for _, besideAReader := range []bool{false, true} {
		t.Run(fmt.Sprintf("besideAReader=%v", besideAReader), func(t *testing.T) {
			withPageCache(t, func(t *testing.T, e *openEnv) {
				e.saveRemote("f", strings.Repeat("o", 8192))
				if besideAReader { // it stays open, and has nothing to do with the write
					r, err := os.Open(e.local("f"))
					require.NoError(t, err)
					defer r.Close()
				}
				program := exec.Command(os.Args[0], "-test.run=^TestAWriteThroughAMapAfterTheCloseLands$")
				program.Env = append(os.Environ(), mapped+"="+e.local("f"))
				out, err := program.CombinedOutput()
				require.NoError(t, err, "%s", out)
				want := strings.Repeat("o", 4096) + "NEW" + strings.Repeat("o", 4093)
				assert.Eventually(t, func() bool { b, err := e.ext.ReadFile(e.remote("f")); return err == nil && string(b) == want },
					10*time.Second, 100*time.Millisecond, "f on HopsFS")
			})
		})
	}
}

// halfReader reads the file on HopsFS and ends half way, as when the connection ends.
type halfReader struct {
	*HdfsReader
	left int64
}

func (r *halfReader) Read(b []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n, err := r.HdfsReader.Read(b[:min(int64(len(b)), r.left)])
	r.left -= int64(n)
	return n, err
}

type halfAccessor struct {
	HdfsAccessor
	halve atomic.Bool
}

func (h *halfAccessor) OpenRead(p string) (ReadSeekCloser, error) {
	r, err := h.HdfsAccessor.OpenRead(p)
	if err == nil && h.halve.Load() {
		hr := r.(*HdfsReader)
		return &halfReader{HdfsReader: hr, left: hr.Size() / 2}, nil
	}
	return r, err
}

// The copy that a write is made in ends early. The program gets the error, and HopsFS keeps the file.
func TestACopyThatEndsEarlyIsNoFile(t *testing.T) {
	for _, staging := range []bool{true, false} { // copied at the open, or at the first write
		t.Run(fmt.Sprintf("staging=%v", staging), func(t *testing.T) {
			withNodes(t, staging, func(e *nodeEnv, size int) {
				half := &halfAccessor{HdfsAccessor: e.acc.HdfsAccessor}
				e.acc.HdfsAccessor = half
				old := strings.Repeat("o", size)
				e.put("f", old)
				file := e.lookup("f")
				half.halve.Store(staging)
				h, err := e.open(file, fuse.OpenReadWrite)
				if !staging {
					require.NoError(e.t, err)
					half.halve.Store(true)
					err = e.write(h, "NEW")
				}
				assert.Equal(e.t, syscall.EIO, err)
				if h != nil {
					e.close(h)
				}
				same(e.t, old, e.onHopsFS("f"), "f on HopsFS")
			})
		})
	}
}

// HopsFS refuses a delete plainly, and another client has saved the file before. The program that holds
// the file open closes it, and its save lands: only a delete that HopsFS made may drop it.
func TestARefusedDeleteKeepsTheProgramsSave(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(h, "NEW"))
		e.put("f", strings.Repeat("s", size))
		require.NoError(e.t, e.ext.Chmod(e.dir, 0555))
		err = e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"})
		require.NoError(e.t, e.ext.Chmod(e.dir, 0755))
		assert.Equal(e.t, syscall.EPERM, err)
		e.close(h)
		same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// Another client has the file open for writing, or was killed while it had. A save through the mount
// lands at once, and does not wait for that client's lease.
func TestASaveOverAFileThatAnotherClientHasOpen(t *testing.T) {
	for _, killed := range []bool{false, true} {
		t.Run(fmt.Sprintf("killed=%v", killed), func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
				require.NoError(e.t, err)
				require.NoError(e.t, e.write(h, "NEW"))

				tls, err := testTLSEnabled()
				require.NoError(e.t, err)
				acc, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tls, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
				require.NoError(e.t, err)
				require.NoError(e.t, acc.EnsureConnected())
				defer acc.Close()
				w, err := acc.CreateFileWithGroup(path.Join(e.dir, "f"), 0644, true, "")
				require.NoError(e.t, err)
				_, err = w.Write([]byte(strings.Repeat("s", size)))
				require.NoError(e.t, err)
				if killed {
					require.NoError(e.t, acc.Close()) // its connection ends, and HopsFS keeps its lease
				}

				start := time.Now()
				e.close(h)
				assert.Less(e.t, time.Since(start), 5*time.Second, "the close")
				same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
			})
		})
	}
}

// A handle opened for reading and writing that has not written yet keeps every open on its file, so a
// delete here finds it, and what it writes after that does not come back.
func TestAHandleThatMayWriteKeepsTheNode(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		old := strings.Repeat("o", size)
		e.put("f", old)
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(e.t, err)
		e.put("f", strings.Repeat("s", size+1))
		file.sharedUntil = time.Time{}
		beside, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(e.t, err)
		same(e.t, old, e.read(beside, size), "the open beside it reads")
		require.NoError(e.t, e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}))
		require.NoError(e.t, e.write(h, "NEW"))
		e.close(beside)
		e.close(h)
		assert.Empty(e.t, e.names())
	})
}

// Opens beside a reader ask HopsFS once in the time that attributes live, and share its copy while the
// file has not changed.
func TestOpensBesideAReaderAskOnce(t *testing.T) {
	for _, staging := range []bool{true, false} {
		t.Run(fmt.Sprintf("staging=%v", staging), func(t *testing.T) {
			withNodes(t, staging, func(e *nodeEnv, size int) {
				e.put("f", strings.Repeat("o", size))
				file := e.lookup("f")
				h, err := e.open(file, fuse.OpenReadOnly)
				require.NoError(e.t, err)
				defer e.close(h)
				file.sharedUntil = time.Time{}
				e.acc.stats.Store(0)
				start := time.Now()
				for i := 0; i < 20; i++ {
					b, err := e.open(file, fuse.OpenReadOnly)
					require.NoError(e.t, err)
					e.close(b)
				}
				assert.LessOrEqual(e.t, e.acc.stats.Load(), 1+int32(time.Since(start)/CacheAttrsTimeDuration), "calls to HopsFS")
			})
		})
	}
}

// HopsFS refuses the upload of a close. The program has the error, and the release tries nothing again.
func TestARefusedCloseIsNotTriedAgainAtTheRelease(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		hooks := e.uploadHooks()
		old := strings.Repeat("o", size)
		e.put("f", old)
		h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(h, "NEW"))
		require.NoError(e.t, e.ext.Chmod(path.Join(e.dir, "f"), 0444))
		require.NoError(e.t, e.ext.Chmod(e.dir, 0555))
		assert.Equal(e.t, syscall.EPERM, h.Flush(ctx, &fuse.FlushRequest{}))
		require.NoError(e.t, e.ext.Chmod(e.dir, 0755))
		tried := hooks.creates.Load()
		require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
		assert.Equal(e.t, tried, hooks.creates.Load(), "uploads")
		same(e.t, old, e.onHopsFS("f"), "f on HopsFS")
	})
}

// The file is deleted, or another one is renamed over it, while its close uploads for longer than the 5 s
// that the change waits. HopsFS refuses the end of the upload before the mount has marked the file. The
// close does not make the file again.
func TestAnUploadThatOutlastsAChangeOfItsName(t *testing.T) {
	for _, change := range []string{"deleted", "replaced"} {
		t.Run(change, func(t *testing.T) {
			withNodes(t, true, func(e *nodeEnv, size int) {
				hooks := e.uploadHooks()
				next := strings.Repeat("s", size)
				e.put("f", strings.Repeat("o", size))
				h, err := e.open(e.lookup("f"), fuse.OpenReadWrite)
				require.NoError(e.t, err)
				require.NoError(e.t, e.write(h, strings.Repeat("n", size)))
				onHopsFS, changed := make(chan bool), make(chan error, 1)
				after := func() {
					close(onHopsFS)
					time.Sleep(2 * time.Second) // the first new try of an upload comes at once
				}
				hook := func() {
					if change == "deleted" {
						hooks.afterRemove.Store(&after)
						go func() { changed <- e.root.Remove(ctx, &fuse.RemoveRequest{Name: "f"}) }()
					} else {
						e.put("g", next)
						e.acc.afterRename.Store(&after)
						go func() {
							changed <- e.root.Rename(ctx, &fuse.RenameRequest{OldName: "g", NewName: "f"}, e.root)
						}()
					}
					<-onHopsFS
				}
				hooks.beforeComplete.Store(&hook)
				assert.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}))
				require.NoError(e.t, <-changed)
				require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
				if change == "deleted" {
					assert.Empty(e.t, e.names())
				} else {
					assert.Equal(e.t, []string{"f"}, e.names())
					same(e.t, next, e.onHopsFS("f"), "f on HopsFS")
				}
			})
		})
	}
}

// Another client deletes a file that a program here writes, so HopsFS refuses its close. The close makes
// the file again, over the same connection: that of a new, still empty file goes through too.
func TestARefusedCloseLeavesTheOtherOpenFiles(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		content := strings.Repeat("n", size)
		a, b := e.create("a"), e.create("b")
		require.NoError(e.t, e.write(a, content))
		require.NoError(e.t, e.ext.Remove(path.Join(e.dir, "a")))
		assert.NoError(e.t, a.Flush(ctx, &fuse.FlushRequest{}), "the close of a")
		assert.NoError(e.t, b.Flush(ctx, &fuse.FlushRequest{}), "the close of b")
		require.NoError(e.t, a.Release(ctx, &fuse.ReleaseRequest{}))
		require.NoError(e.t, b.Release(ctx, &fuse.ReleaseRequest{}))
		same(e.t, content, e.onHopsFS("a"), "a on HopsFS")
		assert.Empty(e.t, e.onHopsFS("b"))
	})
}

func (e *nodeEnv) lookupIn(folder, name string) *FileINode {
	dir, err := e.root.Lookup(ctx, folder)
	require.NoError(e.t, err)
	node, err := dir.(*DirINode).Lookup(ctx, name)
	require.NoError(e.t, err)
	return node.(*FileINode)
}

// The folder of an open file is renamed, or swapped with another one, while the close makes the file on
// HopsFS by its path. The save goes with its folder, and the other folder's file stays.
func TestACloseDuringARenameOfItsFolder(t *testing.T) {
	for _, swapped := range []bool{false, true} {
		for _, at := range []string{"before the create", "during the rename"} {
			t.Run(fmt.Sprintf("%s, swapped=%v", at, swapped), func(t *testing.T) {
				withNodes(t, true, func(e *nodeEnv, size int) {
					hooks := e.uploadHooks()
					changed, next := strings.Repeat("n", size), strings.Repeat("s", size)
					require.NoError(e.t, e.ext.Mkdir(path.Join(e.dir, "live"), 0755))
					require.NoError(e.t, e.ext.Mkdir(path.Join(e.dir, "new"), 0755))
					e.put("live/f", strings.Repeat("o", size))
					e.put("new/f", next)
					e.lookupIn("new", "f")
					h, err := e.open(e.lookupIn("live", "f"), fuse.OpenReadWrite)
					require.NoError(e.t, err)
					require.NoError(e.t, e.write(h, changed))

					move := func() error {
						err := e.root.Rename(ctx, &fuse.RenameRequest{OldName: "live", NewName: "old"}, e.root)
						if err == nil && swapped {
							err = e.root.Rename(ctx, &fuse.RenameRequest{OldName: "new", NewName: "live"}, e.root)
						}
						return err
					}
					moved, flushed := make(chan error, 1), make(chan error, 1)
					if at == "before the create" {
						hook := func() {
							done := make(chan bool)
							go func() { moved <- move(); close(done) }()
							select {
							case <-done:
							case <-time.After(3 * time.Second): // it waits for the create
							}
						}
						hooks.beforeCreate.Store(&hook)
						flushed <- h.Flush(ctx, &fuse.FlushRequest{})
					} else {
						hook := func() { // HopsFS has renamed the folder and the mount does not know it yet
							go func() { flushed <- h.Flush(ctx, &fuse.FlushRequest{}) }()
							time.Sleep(time.Second)
						}
						e.acc.afterRename.Store(&hook)
						moved <- move()
					}
					assert.NoError(e.t, <-flushed, "the close")
					require.NoError(e.t, <-moved)
					require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
					same(e.t, changed, e.onHopsFS("old/f"), "old/f on HopsFS")
					if swapped {
						same(e.t, next, e.onHopsFS("live/f"), "live/f on HopsFS")
					}
				})
			})
		}
	}
}

// A reader keeps the file open. A program here saves the file once and ends, and then another client
// saves it. A later open here reads that version, and an append goes behind it.
func TestASaveHereDoesNotHideTheNextOne(t *testing.T) {
	setForTest(t, &CacheAttrsTimeDuration, time.Second)
	withPageCache(t, func(t *testing.T, e *openEnv) {
		appendHere := func(row string) {
			f, err := os.OpenFile(e.local("log"), os.O_WRONLY|os.O_APPEND, 0)
			require.NoError(t, err)
			_, err = f.WriteString(row)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
		e.saveRemote("log", "row 0\n")
		held, err := os.Open(e.local("log"))
		require.NoError(t, err)
		defer held.Close()
		_, err = io.Copy(io.Discard, held)
		require.NoError(t, err)
		appendHere("row 1\n")
		require.Equal(t, "row 0\nrow 1\n", e.readRemote("log"))

		e.saveRemote("log", "row 0\nrow 1\nrow 2\n")
		time.Sleep(CacheAttrsTimeDuration + 100*time.Millisecond)
		assert.Equal(t, "row 0\nrow 1\nrow 2\n", e.readOnly("log"), "an open here reads")
		appendHere("row 3\n")
		assert.Equal(t, "row 0\nrow 1\nrow 2\nrow 3\n", e.readRemote("log"), "log on HopsFS")
	})
}

// Another client has moved f to g and made a new f. A rename of f to g that HopsFS refuses is not taken
// for one that it made: g still has the file that the mount knew as f.
func TestARefusedRenameOfAFileThatMovedIsRefused(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		changed, next := strings.Repeat("n", size), strings.Repeat("s", size)
		e.put("f", strings.Repeat("o", size))
		r, err := e.open(e.lookup("f"), fuse.OpenReadOnly)
		require.NoError(e.t, err)
		require.NoError(e.t, e.ext.Rename(path.Join(e.dir, "f"), path.Join(e.dir, "g")))
		e.put("f", next)
		w, err := e.open(e.lookup("g"), fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, e.write(w, changed))
		assert.Error(e.t, e.root.Rename2(ctx, &fuse.Rename2Request{OldName: "f", NewName: "g", Flags: fuse.RENAME_NOREPLACE}, e.root))
		e.close(w)
		e.close(r)
		same(e.t, changed, e.onHopsFS("g"), "g on HopsFS")
		same(e.t, next, e.onHopsFS("f"), "f on HopsFS")
	})
}

// A rename of a file with no changes does not wait for a read of it.
func TestARenameDoesNotWaitForAReader(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadOnly)
		require.NoError(e.t, err)
		file.lockData() // as a read does until HopsFS answers
		start := time.Now()
		err = e.root.Rename(ctx, &fuse.RenameRequest{OldName: "f", NewName: "g"}, e.root)
		took := time.Since(start)
		file.unlockData()
		require.NoError(e.t, err)
		assert.Less(e.t, took, unlinkWait)
		e.close(h)
	})
}

func truncatePath(file *FileINode, size uint64) error {
	return file.Setattr(ctx, &fuse.SetattrRequest{Valid: fuse.SetattrSize, Size: size}, &fuse.SetattrResponse{})
}

// A program maps a file and closes it, and the file is truncated by its path. The release uploads that.
func TestATruncateOfAFileThatOnlyAMapHoldsLands(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}))
		require.NoError(e.t, truncatePath(file, 10))
		require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
		assert.Equal(e.t, strings.Repeat("o", 10), e.onHopsFS("f"))
	})
}

// A truncate by path that waits for the upload of the last release finds no copy any more, and says so.
func TestATruncateDuringTheLastReleaseIsAnError(t *testing.T) {
	withNodes(t, true, func(e *nodeEnv, size int) {
		hooks := e.uploadHooks()
		e.put("f", strings.Repeat("o", size))
		file := e.lookup("f")
		h, err := e.open(file, fuse.OpenReadWrite)
		require.NoError(e.t, err)
		require.NoError(e.t, h.Flush(ctx, &fuse.FlushRequest{}))
		require.NoError(e.t, e.write(h, "NEW")) // through a map
		truncated := make(chan any, 1)
		hook := func() {
			go func() {
				defer func() {
					if p := recover(); p != nil {
						truncated <- p
					}
				}()
				truncated <- truncatePath(file, 10)
			}()
			time.Sleep(500 * time.Millisecond)
		}
		hooks.beforeComplete.Store(&hook)
		require.NoError(e.t, h.Release(ctx, &fuse.ReleaseRequest{}))
		assert.Equal(e.t, syscall.EIO, <-truncated)
		same(e.t, "NEW"+strings.Repeat("o", size-3), e.onHopsFS("f"), "f on HopsFS")
	})
}

// HopsFS says that a block is not stored yet. That is an answer, and the connection works.
func TestAnAnswerOfTheNamenodeKeepsTheConnection(t *testing.T) {
	assert.False(t, needsReconnect(uploadError(&os.PathError{Op: "close", Path: "/f", Err: syscall.EPROTO})))
	assert.True(t, needsReconnect(uploadError(io.ErrUnexpectedEOF)))
}
