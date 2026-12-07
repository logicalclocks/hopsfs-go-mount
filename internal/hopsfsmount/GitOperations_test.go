// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-git/go-git/v5"
	go_git_config "github.com/go-git/go-git/v5/config"
	"github.com/stretchr/testify/require"
)

const (
	gitBranch   = "master"
	gitUpstream = "upstream"
	gitWorkers  = 16
)

// TestGitOperations stresses the mount with gitWorkers concurrent git
// workloads on one repository, each in its own clone on the mount: clone
// the fork, add its upstream as a remote, fetch, rebase onto it, commit, run
// gc and fsck, delete the clone. Workers alternate between go-git and the
// git CLI for the clone and fetch; the CLI also tries link and symlink, so
// the mount sees both sequences of calls.
func TestGitOperations(t *testing.T) {
	upstream, fork := gitFixtures(t)
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		clients := []struct {
			name          string
			cloneAndFetch func(repoPath string) error
		}{{
			"gitGoGit", func(repoPath string) error {
				repo, err := git.PlainClone(repoPath, false, &git.CloneOptions{URL: "file://" + fork})
				if err != nil {
					return fmt.Errorf("go-git clone: %w", err)
				}
				if _, err := repo.CreateRemote(&go_git_config.RemoteConfig{Name: gitUpstream, URLs: []string{"file://" + upstream}}); err != nil {
					return fmt.Errorf("go-git remote: %w", err)
				}
				refspec := go_git_config.RefSpec(fmt.Sprintf("+refs/heads/%s:refs/remotes/%s/%s", gitBranch, gitUpstream, gitBranch))
				err = repo.Fetch(&git.FetchOptions{RemoteName: gitUpstream, RefSpecs: []go_git_config.RefSpec{refspec}})
				if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
					return fmt.Errorf("go-git fetch: %w", err)
				}
				return nil
			},
		}, {
			"gitCLI", func(repoPath string) error {
				if _, err := runGit("", "clone", "-q", "file://"+fork, repoPath); err != nil {
					return err
				}
				if _, err := runGit(repoPath, "remote", "add", gitUpstream, "file://"+upstream); err != nil {
					return err
				}
				_, err := runGit(repoPath, "fetch", "-q", gitUpstream, gitBranch)
				return err
			},
		}}

		var wg sync.WaitGroup
		for i := range gitWorkers {
			client := clients[i%len(clients)]
			repoPath := filepath.Join(mountPoint, fmt.Sprintf("%s%d", client.name, i))
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := gitWorkflow(t, repoPath, client.cloneAndFetch); err != nil {
					t.Errorf("%s: %v", repoPath, err)
				}
			}()
		}
		wg.Wait()
	})
}

// gitWorkflow removes what an earlier run left at repoPath, has cloneAndFetch
// clone the fork there and fetch upstream, then runs the rest of the workflow
// with the git CLI and deletes the clone.
func gitWorkflow(t *testing.T, repoPath string, cloneAndFetch func(string) error) error {
	if _, err := os.Stat(repoPath); err == nil {
		if err := rmDir(t, repoPath); err != nil {
			return fmt.Errorf("remove the previous run's %s: %w", repoPath, err)
		}
	}
	if err := cloneAndFetch(repoPath); err != nil {
		return err
	}
	steps := [][]string{
		{"config", "user.name", "Admin"},
		{"config", "user.email", "admin@hopsworks.ai"},
		{"rebase", gitUpstream + "/" + gitBranch, gitBranch},
	}
	for _, args := range steps {
		if _, err := runGit(repoPath, args...); err != nil {
			return err
		}
	}
	// The rebase replayed the fork's commit onto upstream's.
	for _, name := range []string{"fork.txt", "upstream.txt"} {
		if _, err := os.Stat(filepath.Join(repoPath, name)); err != nil {
			return fmt.Errorf("after the rebase: %w", err)
		}
	}
	if err := os.WriteFile(filepath.Join(repoPath, "dir00", "file00"), []byte("changed on the mount\n"), 0644); err != nil {
		return err
	}
	steps = [][]string{
		{"commit", "-q", "-a", "-m", "change on the mount"},
		{"gc", "-q"},
		{"fsck", "--no-progress", "--strict"},
	}
	for _, args := range steps {
		if _, err := runGit(repoPath, args...); err != nil {
			return err
		}
	}
	count, err := runGit(repoPath, "rev-list", "--count", "HEAD")
	if err != nil {
		return err
	}
	// base, upstream's commit, the fork's commit, the change on the mount
	if strings.TrimSpace(count) != "4" {
		return fmt.Errorf("HEAD has %s commits, want 4", strings.TrimSpace(count))
	}
	if status, err := runGit(repoPath, "status", "--porcelain"); err != nil || status != "" {
		return fmt.Errorf("git status: %q, %v", status, err)
	}
	if err := rmDir(t, repoPath); err != nil {
		return fmt.Errorf("delete %s: %w", repoPath, err)
	}
	if _, err := os.Stat(repoPath); !os.IsNotExist(err) {
		return fmt.Errorf("%s still there after the delete: %v", repoPath, err)
	}
	return nil
}

// gitFixtures creates, on local disk, an upstream repository and a fork of it
// whose master branches each have one commit the other lacks. The tree has
// 50 files in 5 directories, up to 128 KB each, and one 8 MB file, all of
// random content, so the packs carry large incompressible objects.
func gitFixtures(t *testing.T) (upstream, fork string) {
	t.Helper()
	dir := t.TempDir()
	upstream = filepath.Join(dir, "upstream")
	fork = filepath.Join(dir, "fork")
	run := func(dir string, args ...string) {
		t.Helper()
		identity := []string{"-c", "user.name=fixture", "-c", "user.email=fixture@hopsworks.ai"}
		out, err := runGit(dir, append(identity, args...)...)
		require.NoError(t, err, out)
	}
	write := func(path string, size int) {
		t.Helper()
		data := make([]byte, size)
		_, err := rand.Read(data)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
		require.NoError(t, os.WriteFile(path, data, 0644))
	}

	run("", "init", "-q", "-b", gitBranch, upstream)
	for d := 0; d < 5; d++ {
		for f := 0; f < 10; f++ {
			write(filepath.Join(upstream, fmt.Sprintf("dir%02d", d), fmt.Sprintf("file%02d", f)), 1024<<(f%8))
		}
	}
	write(filepath.Join(upstream, "blob.bin"), 8<<20)
	run(upstream, "add", "-A")
	run(upstream, "commit", "-q", "-m", "base")

	run("", "clone", "-q", upstream, fork)
	write(filepath.Join(fork, "fork.txt"), 4096)
	run(fork, "add", "-A")
	run(fork, "commit", "-q", "-m", "fork's commit")

	write(filepath.Join(upstream, "upstream.txt"), 4096)
	run(upstream, "add", "-A")
	run(upstream, "commit", "-q", "-m", "upstream's commit")
	return upstream, fork
}

// runGit runs git in dir, or in the current directory when dir is empty, and
// returns its standard output; the error carries standard error.
// safe.directory, because git refuses a repository owned by a user other
// than the caller.
func runGit(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-c", "safe.directory=*"}, args...)...)
	cmd.Dir = dir
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return string(out), fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, stderr.String())
	}
	return string(out), nil
}
