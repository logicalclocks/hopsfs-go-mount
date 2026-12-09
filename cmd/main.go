// Copyright (c) Microsoft. All rights reserved.
// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	_ "bazil.org/fuse/fs/fstestutil"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
)

func main() {
	retryPolicy := hopsfsmount.NewDefaultRetryPolicy(hopsfsmount.WallClock{})
	hopsfsmount.ParseArgsAndInitLogger(retryPolicy)
	hopsfsmount.SetMemoryLimitFromCgroup()

	// Initialize connection username once at startup
	if err := hopsfsmount.InitConnectionUser(); err != nil {
		logger.Fatal(fmt.Sprintf("Failed to initialize connection user: %v", err), nil)
	}

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	hopsRpcAddress := flag.Arg(0)
	mountPoint := flag.Arg(1)
	createStagingDir()

	allowedPrefixes := strings.Split(hopsfsmount.AllowedPrefixesString, ",")

	tlsConfig := hopsfsmount.TLSConfig{
		TLS:               hopsfsmount.Tls,
		RootCABundle:      hopsfsmount.RootCABundle,
		ClientCertificate: hopsfsmount.ClientCertificate,
		ClientKey:         hopsfsmount.ClientKey,
	}

	newConnector := func() (hopsfsmount.HdfsAccessor, error) {
		hdfsAccessor, err := hopsfsmount.NewHdfsAccessor(hopsRpcAddress, hopsfsmount.WallClock{}, tlsConfig)
		if err != nil {
			return nil, err
		}
		return hopsfsmount.NewFaultTolerantHdfsAccessor(hdfsAccessor, retryPolicy), nil
	}
	ftHdfsAccessors := make([]hopsfsmount.HdfsAccessor, hopsfsmount.Connectors)
	for i := 0; i < hopsfsmount.Connectors; i++ {
		var err error
		if ftHdfsAccessors[i], err = newConnector(); err != nil {
			logger.Fatal(fmt.Sprintf("Error/NewHopsFSAccessor: %v ", err), nil)
		}
	}
	logger.Info(fmt.Sprintf("Create %d file system clients, up to %d more on demand", len(ftHdfsAccessors), hopsfsmount.ExtraConnectors), nil)

	if strings.Compare(hopsfsmount.MntSrcDir, "/") != 0 {
		err := checkSrcMountPath(ftHdfsAccessors[0])
		if err != nil {
			logger.Fatal(fmt.Sprintf("Unable to mount the file system as source mount directory is not accessible. Error: %v ", err), nil)
		}
	}

	// Wrapping with FaultTolerantHdfsAccessor

	if !hopsfsmount.LazyMount && ftHdfsAccessors[0].EnsureConnected() != nil {
		logger.Fatal("Can't establish connection to HopsFS, mounting will NOT be performend (this can be suppressed with -lazy", nil)
	}

	// Creating the virtual file system
	virtualDirectories, err := hopsfsmount.ParseVirtualDirectoriesSpec(hopsfsmount.VirtualDirectoriesSpec)
	if err != nil {
		logger.Fatal(fmt.Sprintf("Error parsing virtual directory config: %v", err), nil)
	}
	var virtualDirectoryOption hopsfsmount.FileSystemOption
	if len(virtualDirectories) > 0 {
		virtualDirectoryOption = hopsfsmount.WithVirtualDirectories(virtualDirectories)
	}

	fileSystem, err := hopsfsmount.NewFileSystem(ftHdfsAccessors, hopsfsmount.MntSrcDir, allowedPrefixes, hopsfsmount.ReadOnly, hopsfsmount.DelaySyncUntilClose, retryPolicy, hopsfsmount.WallClock{},
		virtualDirectoryOption, hopsfsmount.WithExtraConnectors(hopsfsmount.ExtraConnectors, newConnector))
	if err != nil {
		logger.Fatal(fmt.Sprintf("Error/NewFileSystem: %v ", err), nil)
	}

	mountOptions := hopsfsmount.GetMountOptions(hopsfsmount.ReadOnly)
	c, err := fileSystem.Mount(mountPoint, mountOptions...)
	if err != nil {
		logger.Fatal(fmt.Sprintf("Failed to mount FS. Error: %v", err), nil)
	}
	logger.Info(fmt.Sprintf("Mounted successfully. HopsFS src dir: %s ", hopsfsmount.MntSrcDir), nil)

	// Increase the maximum number of file descriptor from 1K to 1M in Linux
	rLimit := syscall.Rlimit{
		Cur: 1024 * 1024,
		Max: 1024 * 1024}
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rLimit); err != nil {
		logger.Error(fmt.Sprintf("Failed to increase file descriptor limit: %v", err), logger.Fields{})
	}
	hopsfsmount.InitStagingFileCache()

	// Taken by whichever ends the process first, a signal or Serve returning,
	// and never released: the other waits on it until the process exits.
	var exitMu sync.Mutex
	go func() {
		x := <-sigs
		logger.Info(fmt.Sprintf("Received signal: %s", x.String()), nil)
		exitMu.Lock()
		// Exits without waiting for Serve, which never returns where another
		// process owns the kernel mount (the CSI sidecar, whose fusermount3 does
		// nothing on an unmount). Every close() that returned has uploaded its
		// file in FLUSH; a file still open fails its close.
		unmountAndExit(fileSystem, mountPoint)
	}()
	err = fileSystem.Serve(c)
	// Logged before the lock: a signal handled at the same moment exits 0.
	if err != nil {
		logger.Error(fmt.Sprintf("Failed to serve FS. Error: %v", err), nil)
	}
	exitMu.Lock()
	if err != nil {
		os.Exit(1)
	}
	unmountAndExit(fileSystem, mountPoint)
}

// unmountAndExit shuts down the staging cache, unmounts and exits 0. The
// unmount fails where the mount was already detached, as by the legacy
// container's preStop umount -l, which also ends Serve when no file is open.
func unmountAndExit(fileSystem *hopsfsmount.FileSystem, mountPoint string) {
	if hopsfsmount.StagingCache != nil {
		hopsfsmount.StagingCache.Shutdown()
	}
	if err := fileSystem.Unmount(mountPoint); err != nil {
		logger.Warn(fmt.Sprintf("Unable to unmount FS on exit. Error: %v", err), nil)
	}
	os.Exit(0)
}

func createStagingDir() {
	if err := os.MkdirAll(hopsfsmount.StagingDir, 0700); err != nil {
		logger.Error(fmt.Sprintf("Failed to create stageDir: %s. Error: %v", hopsfsmount.StagingDir, err), logger.Fields{})
	}
}

func checkSrcMountPath(hdfsAccessor hopsfsmount.HdfsAccessor) error {
	_, err := hdfsAccessor.Stat(hopsfsmount.MntSrcDir)
	if err != nil {
		return err
	}
	return nil
}
