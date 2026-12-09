// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// These tests run the hopsfs-mount binary against a live HopsFS and end it,
// mostly with SIGTERM.

const exitTestBound = 5 * time.Second

type mountProcess struct {
	cmd    *exec.Cmd
	dir    string
	output *lockedBuffer
	done   chan struct{}
	err    error
}

// lockedBuffer takes the process's stdout and stderr: os/exec writes it from
// its own goroutine until Wait returns, and a test reads it at any time.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// buildMountBinary returns HOPSFS_MOUNT_BIN when set (a host without a Go
// toolchain), else builds ./cmd.
func buildMountBinary(t *testing.T) string {
	t.Helper()
	if bin := strings.TrimSpace(os.Getenv("HOPSFS_MOUNT_BIN")); bin != "" {
		return bin
	}
	bin := filepath.Join(t.TempDir(), "hopsfs-mount")
	build := exec.Command("go", "build", "-tags", "osusergo,netgo", "-o", bin, "hopsworks.ai/hopsfsmount/cmd")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build of the mount binary failed: %v\n%s", err, out)
	}
	return bin
}

// startMountProcess mounts srcDir with the binary, env added to this
// process's environment.
func startMountProcess(t *testing.T, bin string, srcDir string, env []string) *mountProcess {
	t.Helper()
	userName, err := testConnectionUserName()
	if err != nil {
		t.Fatalf("%v", err)
	}
	tlsEnabled, err := testTLSEnabled()
	if err != nil {
		t.Fatalf("%v", err)
	}
	p := &mountProcess{dir: t.TempDir(), output: &lockedBuffer{}, done: make(chan struct{})}
	p.cmd = exec.Command(bin,
		"-logLevel", "info",
		"-stageDir", t.TempDir(),
		"-srcDir", srcDir,
		"-hopsFSUserName", userName,
		"-tls="+strconv.FormatBool(tlsEnabled),
		"-rootCABundle", RootCABundle,
		"-clientCertificate", ClientCertificate,
		"-clientKey", ClientKey,
		testNameNodeAddress(), p.dir)
	if env != nil {
		p.cmd.Env = append(os.Environ(), env...)
	}
	p.cmd.Stdout = p.output
	p.cmd.Stderr = p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start of the mount binary failed: %v", err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			p.cmd.Process.Kill()
			<-p.done
		}
		// An exit leaves the kernel mount behind where the unmount did nothing.
		if isMounted(t, p.dir) {
			if out, err := exec.Command("fusermount3", "-zu", p.dir).CombinedOutput(); err != nil {
				t.Errorf("unmount of %s failed: %v\n%s", p.dir, err, out)
			}
		}
	})

	deadline := time.Now().Add(30 * time.Second)
	for !isMounted(t, p.dir) {
		select {
		case <-p.done:
			t.Fatalf("the mount binary exited before mounting: %v\n%s", p.err, p.output.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s was not mounted within 30 s\n%s", p.dir, p.output.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	return p
}

func isMounted(t *testing.T, dir string) bool {
	t.Helper()
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		t.Fatalf("%v", err)
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 4 && fields[4] == dir {
			return true
		}
	}
	return false
}

// terminate sends SIGTERM and returns the exit code and how long the process
// took to end.
func (p *mountProcess) terminate(t *testing.T) (int, time.Duration) {
	t.Helper()
	termAt := time.Now()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM failed: %v", err)
	}
	code := p.waitExit(t, "SIGTERM")
	return code, time.Since(termAt)
}

// waitExit returns the exit code, failing the test when the process has not
// ended within exitTestBound of cause.
func (p *mountProcess) waitExit(t *testing.T, cause string) int {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(exitTestBound):
		t.Fatalf("the mount binary did not exit within %s of %s\n%s", exitTestBound, cause, p.output.String())
	}
	if p.err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(p.err, &exitErr) {
		return exitErr.ExitCode()
	}
	t.Fatalf("wait on the mount binary failed: %v", p.err)
	return -1
}

// newTestBase makes a fresh directory in HopsFS for one test and removes it
// with everything below it at the end.
func newTestBase(t *testing.T, accessor HdfsAccessor) string {
	t.Helper()
	base := uniqueBackendBase("exit_on_signal")
	ensureBackendDir(t, accessor, base, base)
	t.Logf("HopsFS base %s", base)
	return base
}

func newTestAccessor(t *testing.T) HdfsAccessor {
	t.Helper()
	if err := InitConnectionUser(); err != nil {
		t.Fatalf("Error/InitConnectionUser: %v", err)
	}
	tlsEnabled, err := testTLSEnabled()
	if err != nil {
		t.Fatalf("%v", err)
	}
	accessor, err := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	if err != nil {
		t.Fatalf("Error/NewHdfsAccessor: %v", err)
	}
	if err := accessor.EnsureConnected(); err != nil {
		t.Fatalf("Error/EnsureConnected: %v", err)
	}
	return accessor
}

// createWritten creates name in the mount, writes size random bytes and
// returns the open file and the bytes' sha256.
func createWritten(t *testing.T, p *mountProcess, name string, size int64) (*os.File, string) {
	t.Helper()
	f, err := os.Create(filepath.Join(p.dir, name))
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
	t.Cleanup(func() { f.Close() })
	hash := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(f, hash), rand.Reader, size); err != nil {
		t.Fatalf("write to %s failed: %v", f.Name(), err)
	}
	return f, hex.EncodeToString(hash.Sum(nil))
}

func assertInHopsFS(t *testing.T, accessor HdfsAccessor, path string, size int64, sum string) {
	t.Helper()
	attrs, err := accessor.Stat(path)
	if err != nil {
		t.Fatalf("stat of %s in HopsFS failed: %v", path, err)
	}
	if int64(attrs.Size) != size {
		t.Fatalf("%s in HopsFS has %d bytes, want %d", path, attrs.Size, size)
	}
	r, err := accessor.OpenRead(path)
	if err != nil {
		t.Fatalf("open of %s in HopsFS failed: %v", path, err)
	}
	defer r.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, r); err != nil {
		t.Fatalf("read of %s in HopsFS failed: %v", path, err)
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != sum {
		t.Fatalf("%s in HopsFS has sha256 %s, want %s", path, got, sum)
	}
}

// fusermountIgnoringUnmount returns the environment that puts first on PATH a
// fusermount3 which mounts through the real one and, like the hopsfs CSI
// driver's fusermount3 proxy, does nothing on an unmount.
func fusermountIgnoringUnmount(t *testing.T) []string {
	t.Helper()
	real, err := exec.LookPath("fusermount3")
	if err != nil {
		t.Fatalf("%v", err)
	}
	dir := t.TempDir()
	script := "#!/bin/sh\n" +
		"for arg in \"$@\"; do\n" +
		"  case \"$arg\" in --) break ;; -[!-]*u*) exit 0 ;; esac\n" +
		"done\n" +
		"exec " + real + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(dir, "fusermount3"), []byte(script), 0755); err != nil {
		t.Fatalf("%v", err)
	}
	return []string{"PATH=" + dir + string(os.PathListSeparator) + os.Getenv("PATH")}
}

// The CSI sidecar: another process owns the kernel mount, so the unmount does
// nothing and Serve would never return. A file closed before SIGTERM is whole
// in HopsFS, and the process exits 0 within 1 s.
func TestExitOnSignalWhenAnotherProcessOwnsTheMount(t *testing.T) {
	bin := buildMountBinary(t)
	accessor := newTestAccessor(t)
	base := newTestBase(t, accessor)
	p := startMountProcess(t, bin, base, fusermountIgnoringUnmount(t))

	name := uniqueTestName("exit_mount_owned_elsewhere")
	const size = 1 << 20
	f, sum := createWritten(t, p, name, size)
	if err := f.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	code, elapsed := p.terminate(t)
	if code != 0 {
		t.Fatalf("exit code %d, want 0\n%s", code, p.output.String())
	}
	if elapsed > time.Second {
		t.Fatalf("exit %s after SIGTERM, want under 1 s\n%s", elapsed, p.output.String())
	}
	assertInHopsFS(t, accessor, base+"/"+name, size, sum)
}

// SIGTERM while a program still has a written file open: the process
// unmounts and exits 0 within 1 s instead of serving the file until it is
// closed, and the close then fails.
func TestExitOnSignalWithAFileOpen(t *testing.T) {
	bin := buildMountBinary(t)
	accessor := newTestAccessor(t)
	base := newTestBase(t, accessor)
	p := startMountProcess(t, bin, base, nil)

	f, _ := createWritten(t, p, uniqueTestName("exit_file_open"), 1<<20)

	code, elapsed := p.terminate(t)
	if code != 0 {
		t.Fatalf("exit code %d, want 0\n%s", code, p.output.String())
	}
	if elapsed > time.Second {
		t.Fatalf("exit %s after SIGTERM, want under 1 s\n%s", elapsed, p.output.String())
	}
	if isMounted(t, p.dir) {
		t.Fatalf("%s is still mounted after the exit", p.dir)
	}
	if err := f.Close(); err == nil {
		t.Fatalf("close after the exit succeeded, want an error: the data is not in HopsFS")
	}
}

// The legacy hopsfsmount container: its preStop runs umount -l, then SIGTERM
// comes while a program still has a file open. The exit's own unmount fails,
// and the process still exits 0.
func TestExitOnSignalAfterTheMountWasDetached(t *testing.T) {
	bin := buildMountBinary(t)
	accessor := newTestAccessor(t)
	base := newTestBase(t, accessor)
	p := startMountProcess(t, bin, base, nil)

	createWritten(t, p, uniqueTestName("exit_after_detach"), 1<<20)
	if out, err := exec.Command("fusermount3", "-zu", p.dir).CombinedOutput(); err != nil {
		t.Fatalf("lazy unmount of %s failed: %v\n%s", p.dir, err, out)
	}

	code, _ := p.terminate(t)
	if code != 0 {
		t.Fatalf("exit code %d, want 0\n%s", code, p.output.String())
	}
}

// The legacy hopsfsmount container's preStop umount -l with no file open
// ends Serve before any signal: the process exits 0 although its own unmount
// then fails.
func TestExitWhenTheMountIsDetached(t *testing.T) {
	bin := buildMountBinary(t)
	accessor := newTestAccessor(t)
	base := newTestBase(t, accessor)
	p := startMountProcess(t, bin, base, nil)

	if out, err := exec.Command("fusermount3", "-zu", p.dir).CombinedOutput(); err != nil {
		t.Fatalf("lazy unmount of %s failed: %v\n%s", p.dir, err, out)
	}
	if code := p.waitExit(t, "the unmount"); code != 0 {
		t.Fatalf("exit code %d, want 0\n%s", code, p.output.String())
	}
}
