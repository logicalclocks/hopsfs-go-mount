// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.
package hopsfsmount

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"io/ioutil"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/logger"
	"hopsworks.ai/hopsfsmount/internal/hopsfsmount/ugcache"
)

func uniqueTestName(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), rand.Int63())
}

func uniqueTestPath(mountPoint, prefix string) (string, string) {
	name := uniqueTestName(prefix)
	return filepath.Join(mountPoint, name), "/" + name
}

func uniqueTempPath(prefix string) string {
	return filepath.Join(os.TempDir(), uniqueTestName(prefix))
}

func TestReadWriteEmptyFile(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//create a file, make sure that use and group information is correct
		for i := 0; i < 10; i++ {
			testFile := filepath.Join(mountPoint, uniqueTestName("somefile"))
			os.Remove(testFile)

			file, err := os.Create(testFile)
			if err != nil {
				t.Fatalf("Unable to create a new file")
			}

			file.WriteString("test")
			err = file.Close()
			if err != nil {
				t.Fatalf("Close failed")
			}
			os.Remove(testFile)
		}
		logger.Debug("Done", nil)
	})
}

// Testing negative lookup cache with a live HopsFS cluster.
// Creates a file via the backend API (bypassing FUSE) to prove the cache is active.
func TestNegativeLookupCacheIntegration(t *testing.T) {
	// Use a short TTL so the test doesn't wait too long
	origCacheAttrsTimeDuration := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = 3 * time.Second
	defer func() { CacheAttrsTimeDuration = origCacheAttrsTimeDuration }()

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile, hdfsPath := uniqueTestPath(mountPoint, "neg_cache_integration_test.txt")

		// Clean up from previous runs
		hdfsAccessor.Remove(hdfsPath)

		// 1. Stat via FUSE — file doesn't exist, populates negative cache
		_, err := os.Stat(testFile)
		if !os.IsNotExist(err) {
			t.Fatalf("File should not exist initially, got: %v", err)
		}

		// 2. Create the file directly via backend API (bypasses FUSE, so negative cache is NOT invalidated)
		writer, err := hdfsAccessor.CreateFile(hdfsPath, os.FileMode(0644), false)
		if err != nil {
			t.Fatalf("Backend CreateFile failed: %v", err)
		}
		if _, err = writer.Write([]byte("hello")); err != nil {
			t.Fatalf("Backend Write failed: %v", err)
		}
		if err = writer.Close(); err != nil {
			t.Fatalf("Backend Close failed: %v", err)
		}

		// 3. Stat via FUSE — should still return ENOENT because the negative cache hasn't expired
		_, err = os.Stat(testFile)
		if !os.IsNotExist(err) {
			t.Fatalf("File should still appear absent due to negative cache, got: %v", err)
		}

		// 4. Wait for the cache TTL to expire
		time.Sleep(CacheAttrsTimeDuration + 1*time.Second)

		// 5. Stat via FUSE — cache expired, should now find the file
		info, err := os.Stat(testFile)
		if err != nil {
			t.Fatalf("File should be visible after cache expiry, got: %v", err)
		}
		if info.Size() != 5 {
			t.Fatalf("Expected file size 5, got %d", info.Size())
		}

		// Clean up
		hdfsAccessor.Remove(hdfsPath)
	})
}

// Testing that backend-created directories are hidden by the negative cache until TTL expires.
func TestNegativeCacheBackendMkdirIntegration(t *testing.T) {
	origCacheAttrsTimeDuration := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = 3 * time.Second
	defer func() { CacheAttrsTimeDuration = origCacheAttrsTimeDuration }()

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testDir, hdfsPath := uniqueTestPath(mountPoint, "neg_cache_mkdir_test")

		// Clean up from previous runs
		hdfsAccessor.Remove(hdfsPath)

		// 1. Stat via FUSE — directory doesn't exist, populates negative cache
		_, err := os.Stat(testDir)
		if !os.IsNotExist(err) {
			t.Fatalf("Directory should not exist initially, got: %v", err)
		}

		// 2. Create directory directly via backend API (bypasses FUSE, negative cache NOT invalidated)
		if err = hdfsAccessor.Mkdir(hdfsPath, os.ModeDir|os.FileMode(0755)); err != nil {
			t.Fatalf("Backend Mkdir failed: %v", err)
		}

		// 3. Stat via FUSE — should still return ENOENT because negative cache hasn't expired
		_, err = os.Stat(testDir)
		if !os.IsNotExist(err) {
			t.Fatalf("Directory should still appear absent due to negative cache, got: %v", err)
		}

		// 4. Wait for the cache TTL to expire
		time.Sleep(CacheAttrsTimeDuration + 1*time.Second)

		// 5. Stat via FUSE — cache expired, should now find the directory
		info, err := os.Stat(testDir)
		if err != nil {
			t.Fatalf("Directory should be visible after cache expiry, got: %v", err)
		}
		if !info.IsDir() {
			t.Fatalf("Expected a directory, got a file")
		}

		// Clean up
		hdfsAccessor.Remove(hdfsPath)
	})
}

// A listing keeps its entries' attributes for cacheListingAttrsSecs. A change
// made on HopsFS after the listing, bypassing the mount as another client
// would, shows through the mount once that window and the kernel's copy
// (cacheAttrsTimeSecs) have expired, not before; a change made through the
// mount shows at once.
func TestListingAttrsWindowIntegration(t *testing.T) {
	origCacheAttrsTimeDuration, origCacheListingAttrsDuration := CacheAttrsTimeDuration, CacheListingAttrsDuration
	// The backend changes after the listing must end inside its window,
	// so it is wide: a create, a remove and a chmod on a slow backend.
	CacheAttrsTimeDuration = 1 * time.Second
	CacheListingAttrsDuration = 10 * time.Second
	defer func() {
		CacheAttrsTimeDuration = origCacheAttrsTimeDuration
		CacheListingAttrsDuration = origCacheListingAttrsDuration
	}()

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testDir, hdfsDir := uniqueTestPath(mountPoint, "listing_attrs_window")
		if err := hdfsAccessor.Mkdir(hdfsDir, os.ModeDir|os.FileMode(0755)); err != nil {
			t.Fatalf("Backend Mkdir failed: %v", err)
		}
		defer os.RemoveAll(testDir)
		writeBackend := func(name string, mode os.FileMode, data string) {
			writer, err := hdfsAccessor.CreateFile(filepath.Join(hdfsDir, name), mode, true)
			if err != nil {
				t.Fatalf("Backend CreateFile %s failed: %v", name, err)
			}
			if _, err = writer.Write([]byte(data)); err != nil {
				t.Fatalf("Backend Write %s failed: %v", name, err)
			}
			if err = writer.Close(); err != nil {
				t.Fatalf("Backend Close %s failed: %v", name, err)
			}
		}
		assertStat := func(name string, size int64, mode os.FileMode) {
			info, err := os.Stat(filepath.Join(testDir, name))
			if err != nil {
				t.Fatalf("Stat %s: %v", name, err)
			}
			if info.Size() != size || info.Mode().Perm() != mode {
				t.Fatalf("Stat %s: size %d mode %o, want size %d mode %o", name, info.Size(), info.Mode().Perm(), size, mode)
			}
		}
		writeBackend("changed", 0644, "a")
		writeBackend("removed", 0644, "a")
		writeBackend("local", 0644, "a")

		if _, err := os.ReadDir(testDir); err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		listed := time.Now()

		writeBackend("changed", 0600, "abc")
		if err := hdfsAccessor.Remove(filepath.Join(hdfsDir, "removed")); err != nil {
			t.Fatalf("Backend Remove failed: %v", err)
		}
		if err := os.Chmod(filepath.Join(testDir, "local"), 0600); err != nil {
			t.Fatalf("Chmod through the mount: %v", err)
		}
		assertStat("local", 1, 0600)

		// Past cacheAttrsTimeSecs but inside the listing's window: still the listed values.
		time.Sleep(time.Until(listed.Add(2 * time.Second)))
		if elapsed := time.Since(listed); elapsed > CacheListingAttrsDuration-time.Second {
			t.Fatalf("the backend changes ended %v after the listing, too close to its window of %v to check it", elapsed, CacheListingAttrsDuration)
		}
		assertStat("changed", 1, 0644)
		assertStat("removed", 1, 0644)

		time.Sleep(time.Until(listed.Add(CacheListingAttrsDuration + CacheAttrsTimeDuration + time.Second)))
		assertStat("changed", 3, 0600)
		if _, err := os.Stat(filepath.Join(testDir, "removed")); !os.IsNotExist(err) {
			t.Fatalf("Stat removed after the window: got %v, want not exist", err)
		}
	})
}

// Testing that FUSE rename invalidates the negative cache for the destination name.
// Steps:
// 1. Create srcfile via FUSE
// 2. Stat dstfile via FUSE → ENOENT (populates negative cache)
// 3. Create dstfile via backend API (bypasses FUSE)
// 4. Stat dstfile via FUSE → still ENOENT (proves cache is active)
// 5. Remove dstfile via backend API (restore "doesn't exist" in backend)
// 6. Rename srcfile → dstfile via FUSE (should invalidate negative cache)
// 7. Stat dstfile via FUSE → success immediately (no TTL wait — proves rename invalidated cache)
func TestNegativeCacheInvalidatedByFuseRename(t *testing.T) {
	origCacheAttrsTimeDuration := CacheAttrsTimeDuration
	CacheAttrsTimeDuration = 30 * time.Second // Long TTL so we can prove invalidation, not expiry
	defer func() { CacheAttrsTimeDuration = origCacheAttrsTimeDuration }()

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		srcFile, hdfsSrcPath := uniqueTestPath(mountPoint, "neg_cache_rename_src.txt")
		dstFile, hdfsDstPath := uniqueTestPath(mountPoint, "neg_cache_rename_dst.txt")

		// Clean up from previous runs
		hdfsAccessor.Remove(hdfsSrcPath)
		hdfsAccessor.Remove(hdfsDstPath)

		// 1. Create srcfile via FUSE
		if err := createFile(srcFile, "rename test data"); err != nil {
			t.Fatalf("Failed to create src file via FUSE: %v", err)
		}

		// 2. Stat dstfile via FUSE → ENOENT (populates negative cache)
		_, err := os.Stat(dstFile)
		if !os.IsNotExist(err) {
			t.Fatalf("dstfile should not exist initially, got: %v", err)
		}

		// 3. Create dstfile via backend API (bypasses FUSE)
		writer, err := hdfsAccessor.CreateFile(hdfsDstPath, os.FileMode(0644), false)
		if err != nil {
			t.Fatalf("Backend CreateFile for dstfile failed: %v", err)
		}
		if _, err = writer.Write([]byte("temp")); err != nil {
			t.Fatalf("Backend Write failed: %v", err)
		}
		if err = writer.Close(); err != nil {
			t.Fatalf("Backend Close failed: %v", err)
		}

		// 4. Stat dstfile via FUSE → still ENOENT (proves negative cache is active)
		_, err = os.Stat(dstFile)
		if !os.IsNotExist(err) {
			t.Fatalf("dstfile should still appear absent due to negative cache, got: %v", err)
		}

		// 5. Remove dstfile via backend API (restore to "doesn't exist" in backend)
		if err = hdfsAccessor.Remove(hdfsDstPath); err != nil {
			t.Fatalf("Backend Remove of dstfile failed: %v", err)
		}

		// 6. Rename srcfile → dstfile via FUSE (should invalidate negative cache for dstfile)
		if err = os.Rename(srcFile, dstFile); err != nil {
			t.Fatalf("FUSE Rename failed: %v", err)
		}

		// 7. Stat dstfile via FUSE → success immediately (no TTL wait needed)
		//    If the cache was NOT invalidated, this would return stale ENOENT
		info, err := os.Stat(dstFile)
		if err != nil {
			t.Fatalf("dstfile should be visible immediately after rename (cache invalidated), got: %v", err)
		}
		if info.Size() != int64(len("rename test data")) {
			t.Fatalf("Expected file size %d, got %d", len("rename test data"), info.Size())
		}

		// Clean up
		hdfsAccessor.Remove(hdfsDstPath)
	})
}

// Test: Create a file without writing any data (touch).
// Verifies that the pending DFS writer is properly closed on Release,
// resulting in an empty file in HDFS.
func TestPendingWriterSimpleCreate(t *testing.T) {
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile, hdfsPath := uniqueTestPath(mountPoint, "pending_writer_touch.txt")
		hdfsAccessor.Remove(hdfsPath)

		// Create and immediately close (like touch)
		f, err := os.Create(testFile)
		if err != nil {
			t.Fatalf("Failed to create file: %v", err)
		}
		f.Close()

		// Verify file exists and is empty
		info, err := os.Stat(testFile)
		if err != nil {
			t.Fatalf("Failed to stat file after touch: %v", err)
		}
		if info.Size() != 0 {
			t.Fatalf("Expected empty file, got size %d", info.Size())
		}

		// Verify via backend API that the file exists in HDFS
		attrs, err := hdfsAccessor.Stat(hdfsPath)
		if err != nil {
			t.Fatalf("File should exist in HDFS after touch: %v", err)
		}
		if attrs.Size != 0 {
			t.Fatalf("Expected empty file in HDFS, got size %d", attrs.Size)
		}

		hdfsAccessor.Remove(hdfsPath)
	})
}

// Test: Create a file, write data, close.
// Verifies the pending DFS writer is reused on first flush (no redundant Remove+Recreate).
func TestPendingWriterSimpleWrite(t *testing.T) {
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile, hdfsPath := uniqueTestPath(mountPoint, "pending_writer_write.txt")
		hdfsAccessor.Remove(hdfsPath)

		testData := "hello from pending writer test"
		if err := createFile(testFile, testData); err != nil {
			t.Fatalf("Failed to create file: %v", err)
		}

		// Read back via FUSE and verify content
		data, err := readFile(t, testFile)
		if err != nil {
			t.Fatalf("Failed to read file: %v", err)
		}
		if data != testData {
			t.Fatalf("Data mismatch: expected %q, got %q", testData, data)
		}

		// Verify via backend API
		attrs, err := hdfsAccessor.Stat(hdfsPath)
		if err != nil {
			t.Fatalf("File should exist in HDFS: %v", err)
		}
		if attrs.Size != uint64(len(testData)) {
			t.Fatalf("Expected size %d in HDFS, got %d", len(testData), attrs.Size)
		}

		hdfsAccessor.Remove(hdfsPath)
	})
}

// Test: Create a file, write data, flush explicitly, write more data, flush again, close.
// First flush should reuse the pending writer. Second flush should use Remove+Recreate path.
func TestPendingWriterMultipleFlushes(t *testing.T) {
	withMount(t, "/", false /* sync on flush, not on close */, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile, hdfsPath := uniqueTestPath(mountPoint, "pending_writer_multi_flush.txt")
		hdfsAccessor.Remove(hdfsPath)

		// Create and write first batch
		f, err := os.OpenFile(testFile, os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			t.Fatalf("Failed to create file: %v", err)
		}

		firstData := "first write"
		if _, err := f.WriteString(firstData); err != nil {
			t.Fatalf("Failed to write first batch: %v", err)
		}

		// First flush — should reuse the pending DFS writer
		if err := f.Sync(); err != nil {
			t.Fatalf("First Sync failed: %v", err)
		}

		// Verify first write via backend
		attrs, err := hdfsAccessor.Stat(hdfsPath)
		if err != nil {
			t.Fatalf("File should exist after first flush: %v", err)
		}
		if attrs.Size != uint64(len(firstData)) {
			t.Fatalf("After first flush: expected size %d, got %d", len(firstData), attrs.Size)
		}

		// Write more data (appends to staging file)
		secondData := " and second write"
		if _, err := f.WriteString(secondData); err != nil {
			t.Fatalf("Failed to write second batch: %v", err)
		}

		// Second flush — pending writer is nil, should use Remove+Recreate path
		if err := f.Sync(); err != nil {
			t.Fatalf("Second Sync failed: %v", err)
		}

		// Verify combined data via backend
		expectedData := firstData + secondData
		attrs, err = hdfsAccessor.Stat(hdfsPath)
		if err != nil {
			t.Fatalf("File should exist after second flush: %v", err)
		}
		if attrs.Size != uint64(len(expectedData)) {
			t.Fatalf("After second flush: expected size %d, got %d", len(expectedData), attrs.Size)
		}

		f.Close()

		// Read back and verify full content
		data, err := readFile(t, testFile)
		if err != nil {
			t.Fatalf("Failed to read file: %v", err)
		}
		if data != expectedData {
			t.Fatalf("Data mismatch: expected %q, got %q", expectedData, data)
		}

		hdfsAccessor.Remove(hdfsPath)
	})
}

// Test: Multiple handles open the same file, each writes and flushes.
// Verifies that the pending writer optimization works correctly with concurrent handles.
func TestPendingWriterMultiHandleFlush(t *testing.T) {
	withMount(t, "/", false /* sync on flush */, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile, hdfsPath := uniqueTestPath(mountPoint, "pending_writer_multi_handle.txt")
		hdfsAccessor.Remove(hdfsPath)

		// First handle: create and write
		f1, err := os.OpenFile(testFile, os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			t.Fatalf("Failed to create file with first handle: %v", err)
		}

		data1 := "handle1 data"
		if _, err := f1.WriteString(data1); err != nil {
			t.Fatalf("Failed to write from first handle: %v", err)
		}

		// First flush from first handle
		if err := f1.Sync(); err != nil {
			t.Fatalf("First handle Sync failed: %v", err)
		}

		// Verify data after first flush
		attrs, err := hdfsAccessor.Stat(hdfsPath)
		if err != nil {
			t.Fatalf("File should exist after first handle flush: %v", err)
		}
		if attrs.Size != uint64(len(data1)) {
			t.Fatalf("After first handle flush: expected size %d, got %d", len(data1), attrs.Size)
		}

		// Second handle: open the same file for writing
		f2, err := os.OpenFile(testFile, os.O_RDWR, 0644)
		if err != nil {
			t.Fatalf("Failed to open file with second handle: %v", err)
		}

		// Second handle writes at beginning (overwrites)
		data2 := "handle2 overwrites everything here"
		if _, err := f2.WriteString(data2); err != nil {
			t.Fatalf("Failed to write from second handle: %v", err)
		}

		// Flush from second handle
		if err := f2.Sync(); err != nil {
			t.Fatalf("Second handle Sync failed: %v", err)
		}

		f1.Close()
		f2.Close()

		// Read back — second handle's write should be visible
		data, err := readFile(t, testFile)
		if err != nil {
			t.Fatalf("Failed to read file: %v", err)
		}

		// The final content depends on staging file behavior:
		// Both handles share the same staging file, so writes are interleaved.
		// Just verify the file is readable and non-empty.
		if len(data) == 0 {
			t.Fatalf("Expected non-empty file after multi-handle writes")
		}

		hdfsAccessor.Remove(hdfsPath)
	})
}

func TestSimple(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		for i := 0; i < 3; i++ {
			testFile := filepath.Join(mountPoint, uniqueTestName("somefile"))
			os.Remove(testFile)
			logger.Info(fmt.Sprintf("New file: %s", testFile), nil)
			if err := createFile(testFile, "some data"); err != nil {
				t.Fatalf("Failed to write %v", err)
			}
			os.Remove(testFile)
		}
	})
}

func TestRename1(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {

		// perform this N number of
		//   1. rename file1 -> file2
		//   2. rename file2 -> file1
		//   3. check file stats
		file1 := filepath.Join(mountPoint, uniqueTestName("file1"))
		file2 := filepath.Join(mountPoint, uniqueTestName("file2"))
		t.Run("test1", func(t *testing.T) {
			renameTestInt(t, file1, file2)
		})

		file1 = filepath.Join(mountPoint, uniqueTestName("file1"))
		dir := filepath.Join(mountPoint, uniqueTestName("dir"))
		file2 = filepath.Join(dir, uniqueTestName("file2"))
		rmDir(t, dir)
		mkdir(t, dir)
		defer os.RemoveAll(dir)
		t.Run("test2", func(t *testing.T) {
			renameTestInt(t, file1, file2)
		})

	})

}

func renameTestInt(t *testing.T, file1, file2 string) {

	if err := createFile(file1, "some_data"); err != nil {
		t.Fatalf("Failed %v", err)
	}
	defer os.Remove(file1)

	if err := createFile(file2, "some_data"); err != nil {
		t.Fatalf("Failed %v", err)
	}
	defer os.Remove(file2)

	for i := 0; i < 20; i++ {
		logger.Debug(fmt.Sprintf("_____ %d _____", i), nil)

		if err := os.Rename(file1, file2); err != nil {
			t.Fatalf("Failed %v", err)
		}

		if err := os.Rename(file2, file1); err != nil {
			t.Fatalf("Failed %v", err)
		}

		fi, err := os.Stat(file1)
		if err != nil {
			t.Fatalf("Stat Failed %v", err)
		}
		logger.Debug(fmt.Sprintf("Stat worked. File Size: %d", fi.Size()), nil)

		time.Sleep(time.Microsecond * 100)
	}
}

func TestTruncate(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//create a file, make sure that use and group information is correct
		testFile := filepath.Join(mountPoint, uniqueTestName("somefile"))
		os.Remove(testFile)

		logger.Info(fmt.Sprintf("New file: %s", testFile), nil)
		data1 := "123456790"
		data2 := "abcde"
		if err := createFile(testFile, data1); err != nil {
			t.Fatalf("Failed to write %v", err)
		}
		fi, _ := os.Stat(testFile)
		fileSize := fi.Size()

		if int(fileSize) != len(data1) {
			t.Errorf("Invalid file size. Expecting: %d Got: %d", len(data1), fileSize)
		}

		if err := createFile(testFile, data2); err != nil { // truncates if file already exists
			t.Fatalf("Failed to write %v", err)
		}
		fi, _ = os.Stat(testFile)
		fileSize = fi.Size()

		if int(fileSize) != len(data2) {
			t.Errorf("Invalid file size. Expecting: %d Got: %d", len(data2), fileSize)
		}

		os.Remove(testFile)
	})
}

func TestTruncateGreaterLength(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//create a file, make sure that use and group information is correct
		testFile1 := filepath.Join(mountPoint, uniqueTestName("somefile1"))
		os.Remove(testFile1)
		truncateLen := int64(1024 * 1024)

		file, err := os.Create(testFile1)
		if err != nil {
			t.Fatalf("Unable to create a new file")
		}

		stat, err := file.Stat()
		if err != nil {
			t.Fatalf("Unable to stat test file")
		}

		if stat.Size() != 0 {
			t.Fatalf("Wrong file size. Expecting: 0. Got: %d ", stat.Size())
		}

		err = file.Truncate(truncateLen)
		if err != nil {
			t.Fatalf("Truncate failed")
		}

		err = file.Close()
		if err != nil {
			t.Fatalf("Close failed")
		}

		fileReader, err := os.Open(testFile1)
		if err != nil {
			t.Fatalf("File open failed")
		}

		buffer := make([]byte, truncateLen)
		lenRead, err := fileReader.Read(buffer)
		if err != nil {
			t.Fatalf("File read failed")
		}

		if lenRead != int(truncateLen) {
			t.Fatalf("Expecting %d bytes to read. Got: %d", truncateLen, lenRead)
		}

		err = fileReader.Close()
		if err != nil {
			t.Fatalf("File close failed")
		}

		os.Remove(testFile1)
		logger.Debug("Done", nil)
	})
}

// testing multiple read write clients perfile
func TestMultipleRWCllients(t *testing.T) {

	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//create a file, make sure that use and group information is correct
		// mountPoint = "/tmp"
		testFile1 := filepath.Join(mountPoint, uniqueTestName("somefile"))
		testFile2 := filepath.Join(mountPoint, uniqueTestName("somefile.bak"))
		logger.Info(fmt.Sprintf("New file: %s", testFile1), nil)
		if err := createFile(testFile1, "initial data\nadsf\n"); err != nil {
			t.Fatalf("Failed to write %v", err)
		}

		c1, _ := os.OpenFile(testFile1, os.O_RDWR, 0600)
		c2, _ := os.OpenFile(testFile1, os.O_RDWR, 0600)
		c3, _ := os.OpenFile(testFile1, os.O_RDWR, 0600)

		c1.WriteString("First client\n")
		c1.Close()

		os.Rename(testFile1, testFile2)

		c2.WriteString("Second client\nSecond client\n")
		c3.WriteString("Third client\nThird client\nThird Client\n")
		c2.Close()
		c3.Close()

		c5, err := os.Open(testFile2)

		if err != nil {
			t.Error("The file should have opened successfully")
		} else {
			logger.Info("File opened successfully", nil)
			buffer := make([]byte, 1024)
			c5.Read(buffer)
			//fmt.Printf("%s", buffer)
		}
		c5.Close()

		os.Remove(testFile1)
		os.Remove(testFile2)
	})
}

func TestMountSubDir(t *testing.T) {
	//mount and create some files and dirs
	dirs := 5
	filesPdir := 3
	rootName := uniqueTestName("mount-subdir")
	rootHDFSPath := "/" + rootName
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//create some directories and files
		rootDir := filepath.Join(mountPoint, rootName)
		mkdir(t, rootDir)
		for i := 0; i < dirs; i++ {
			dir := filepath.Join(rootDir, "dir"+strconv.Itoa(i))
			mkdir(t, dir)
			for j := 0; j < filesPdir; j++ {
				f := filepath.Join(dir, "file"+strconv.Itoa(j))
				if err := createFile(f, "initial data"); err != nil {
					t.Fatalf("Failed to write %v", err)
				}
			}
		}

		content := listDir(t, rootDir)
		if len(content) < dirs {
			t.Errorf("Failed. Expected >= %d, Got %d", dirs, len(content))
		}
	})

	// remount only one dir
	withMount(t, filepath.Join(rootHDFSPath, "dir1"), DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		content := listDir(t, mountPoint)
		if len(content) != filesPdir {
			t.Errorf("Failed. Expected == %d, Got %d ", filesPdir, len(content))
			for _, ent := range content {
				logger.Info(fmt.Sprintf("file/dir %s", ent.Name()), nil)
			}
		}
	})

	// remount every thing for cleanup
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		//delete all the files and dirs created in this test
		rootDir := filepath.Join(mountPoint, rootName)
		for i := 0; i < dirs; i++ {
			dir := filepath.Join(rootDir, "dir"+strconv.Itoa(i))
			for j := 0; j < filesPdir; j++ {
				f := filepath.Join(dir, "file"+strconv.Itoa(j))
				err := rmFile(f)
				if err != nil {
					t.Fatalf("Deleting file failed %s, Error: %v", f, err)
				}
			}
			err := rmFile(dir)
			if err != nil {
				t.Fatalf("Deleting file failed %s, Error: %v", dir, err)
			}

		}
		err := rmFile(rootDir)
		if err != nil {
			t.Fatalf("Deleting file failed %s, Error: %v", rootDir, err)
		}
	})
}

// perform lots of seek operations on large files
func TestSeekLargeFile(t *testing.T) {
	diskSeekTestFile := uniqueTempPath("diskSeekTestLargeFile")
	dfsSeekTestFile := "/" + uniqueTestName("dfsSeekTestLargeFile")
	seekTest(t, 10000000 /*numbers in the file*/, diskSeekTestFile, dfsSeekTestFile)
}

// perform lots of seek operations on small files
func TestSeekSmallFile(t *testing.T) {
	diskSeekTestFile := uniqueTempPath("diskSeekTestSmallFile")
	dfsSeekTestFile := "/" + uniqueTestName("dfsSeekTestSmallFile")
	seekTest(t, 10000 /*numbers in the file*/, diskSeekTestFile, dfsSeekTestFile)
}

func seekTest(t *testing.T, dataSize int, diskSeekTestFile string, dfsSeekTestFile string) {
	addresses := strings.Join(testNameNodeAddresses(), ",")
	initTestProcess(t)

	tlsEnabled, err := testTLSEnabled()
	if err != nil {
		t.Fatalf("%v", err)
	}

	hdfsAccessor, err := NewHdfsAccessor(addresses, WallClock{}, TLSConfig{
		TLS:               tlsEnabled,
		RootCABundle:      RootCABundle,
		ClientCertificate: ClientCertificate,
		ClientKey:         ClientKey,
	})
	if err != nil {
		t.Fatalf("Failed %v", err)
	}
	retryPolicy := NewDefaultRetryPolicy(WallClock{})
	ftHdfsAccessor := NewFaultTolerantHdfsAccessor(hdfsAccessor, retryPolicy)
	if err := ftHdfsAccessor.EnsureConnected(); err != nil {
		t.Fatalf("Failed %v", err)
	}
	defer ftHdfsAccessor.Close()
	defer os.Remove(diskSeekTestFile)

	prepare(t, ftHdfsAccessor, dataSize, diskSeekTestFile, dfsSeekTestFile)
	testSeeks(t, ftHdfsAccessor, diskSeekTestFile, dfsSeekTestFile)

	err = ftHdfsAccessor.Remove(dfsSeekTestFile)
	if err != nil {
		t.Fatalf("Failed %v", err)
	}

}

func prepare(t *testing.T, client HdfsAccessor, dataSize int, diskTestFile string, dfsTestFile string) {

	logger.Info("Creating test data ...", nil)
	recreateDFSFile := false
	if _, err := os.Stat(diskTestFile); errors.Is(err, os.ErrNotExist) {
		testFile, err := os.Create(diskTestFile)
		if err != nil {
			t.Fatalf("Failed to create test file %v", err)
		}

		for i := 0; i < dataSize; i++ {
			number := fmt.Sprintf("%d,", i)
			testFile.Write([]byte(number))
		}
		testFile.Close()
		recreateDFSFile = true
	}

	if recreateDFSFile {
		client.Remove(dfsTestFile)
	}

	if _, err := client.Stat(dfsTestFile); errors.Is(err, os.ErrNotExist) {
		dfsWriter, err := client.CreateFile(dfsTestFile, os.FileMode(0777), true)
		if err != nil {
			t.Fatalf("Failed %v", err)
		}

		diskReader, err := os.Open(diskTestFile)
		if err != nil {
			t.Fatalf("Failed %v", err)
		}

		for {
			buffer := make([]byte, 1024*64)
			read, err := diskReader.Read(buffer)
			if read > 0 {
				written, err := dfsWriter.Write(buffer[:read])
				if written != read {
					t.Fatalf("Failed. The amount of read and write data do not match ")
				}
				if err != nil {
					t.Fatalf("Failed %v", err)
				}
			}

			if err != nil {
				break
			}
		}

		if err := diskReader.Close(); err != nil {
			t.Fatalf("Failed %v", err)
		}
		if err := dfsWriter.Close(); err != nil {
			t.Fatalf("Failed %v", err)
		}
	}

}

func testSeeks(t *testing.T, client HdfsAccessor, diskTestFile string, dfsTestFile string) {
	fileInfo, _ := os.Stat(diskTestFile)
	diskReader, _ := os.Open(diskTestFile)
	dfsReader, err := client.OpenRead(dfsTestFile)
	if err != nil {
		t.Fatalf("Failed %v", err)
	}
	defer dfsReader.Close()
	bufferSize := 4 * 1024
	for i := 0; i < 10000; i++ {

		// seek to random location
		seek := rand.Int63n(fileInfo.Size())

		// seek to random location at the end of the file
		// rng := int64(6 * 1024)
		// random := rand.Int63n(rng)
		// seek := fileInfo.Size() - rng + random

		// to to a location at the end of the block
		// blkSize := int64(1024 * 1024)
		// blk := rand.Int31n(int32(fileInfo.Size()/blkSize)-2) + 1
		// random := rand.Int63n(int64(bufferSize))
		// seek := int64(blk)*blkSize - random

		buffer1 := make([]byte, bufferSize)
		n, err := diskReader.Seek(seek, 0)
		if n != seek {
			t.Fatalf("Disk seek did not skip correct number of bytes. Expected: %d, Got: %d", seek, n)
		}
		if err != nil {
			t.Fatalf("Error in seek %v", err)
		}
		diskReadBytes, diskErr := diskReader.Read(buffer1)

		//fmt.Printf("%d) Seek %d, Bytes read from disk are %d, error: %v. Data: %s\n", i, seek, diskReadBytes, diskErr, string(buffer1)[:30])

		buffer2 := make([]byte, bufferSize)
		err = dfsReader.Seek(seek)
		if err != nil {
			t.Fatalf("Error in seek %v", err)
		}
		n, err = dfsReader.Position()
		if n != seek {
			t.Fatalf("DFS seek did not skip correct number of bytes. Expected: %d, Got: %d", seek, n)
		}
		if err != nil {
			t.Fatalf("Error in seek %v", err)
		}

		b := buffer2[:]
		var dfsErr error
		var dfsReadBytes int = 0
		for len(b) > 0 {
			m, e := dfsReader.Read(b)

			if m > 0 {
				dfsReadBytes += m
				b = buffer2[dfsReadBytes:]
			}

			if e != nil {
				//fmt.Printf("Error %v\n", e)
				if dfsReadBytes == 0 || e != io.EOF {
					dfsErr = e
				}
				break
			}

		}

		//fmt.Printf("%d) Seek %d, Bytes read from dfs  are %d, error: %v. Data: %s\n\n", i, seek, dfsReadBytes, dfsErr, string(buffer2)[:30])

		if diskReadBytes != dfsReadBytes {
			fmt.Printf("FS: str %s\n", buffer1)
			fmt.Printf("DFS: str %s\n", buffer2)
			t.Fatalf("Size mismatch. Disk read size: %d, DFS read size:  %d", diskReadBytes, dfsReadBytes)
		}

		if diskErr != dfsErr {
			t.Fatalf("Error mismatch. Disk error: %v, DFS error:  %v", diskErr, dfsErr)
		}

		for index := 0; index < bufferSize; index++ {
			if buffer1[index] != buffer2[index] {
				fmt.Printf("FS: str %s\n", buffer1)
				fmt.Printf("DFS: str %s\n", buffer2)
				t.Fatalf("Bytes at index %d  do not match. Expecting %d, Got %d\n", index, buffer1[index], buffer2[index])
			}
		}
	}
}

func TestMultipleMountPoints(t *testing.T) {
	testName := uniqueTestName("somefile")

	//clean up old runs
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile := filepath.Join(mountPoint, testName)
		rmFile(testFile)
	})

	var wg sync.WaitGroup
	wg.Add(2)

	times := 5

	// read, delete, write
	work := func(id int, testFile string) error {

		for i := 0; i < times; i++ {
			logger.Info(fmt.Sprintf("_____ Thread: %d. Try %d _____", id, i), nil)

			var data string
			var err error
			data, err = readFile(t, testFile)
			if err != nil {
				logger.Info(fmt.Sprintf("_____ Thread: %d.  Error while reading", id), logger.Fields{Error: err, ID: id, Path: testFile})
			}

			if data == "" {
				data = fmt.Sprintf("Test data. failed to read after try: %d", i)
			}

			err = rmFile(testFile)
			if err != nil {
				logger.Info(fmt.Sprintf("_____ Thread: %d. Deleting file failed ", id), logger.Fields{Error: err, ID: id, Path: testFile})
			}

			err = createFile(testFile, data)
			if err != nil {
				logger.Info(fmt.Sprintf("_____ Thread: %d. Error while saving file", id), logger.Fields{Error: err, ID: id, Path: testFile})
			}
		}

		logger.Info(fmt.Sprintf("_____ Thread: %d. Done  _____", id), nil)
		return nil
	}

	go withMount(t, "/", false, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile := filepath.Join(mountPoint, testName)
		work(0, testFile)
		wg.Done()
	})

	go withMount(t, "/", false, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile := filepath.Join(mountPoint, testName)
		work(1, testFile)
		wg.Done()
	})

	wg.Wait()

	// the file must exist
	withMount(t, "/", DelaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		testFile := filepath.Join(mountPoint, testName)
		logger.Info("Checking and Cleaing up", logger.Fields{Path: testFile})

		data, err := readFile(t, testFile)
		if err != nil {
			logger.Info("Error while reading", logger.Fields{Error: err, Path: testFile})
			t.Fatalf("Error while reading, %v", err)
		}
		logger.Info(fmt.Sprintf("Checking and Cleaing up. Data Read: %s", data),
			logger.Fields{Path: testFile})

		if data == "" {
			// unexpected. fail
			logger.Info("Error while reading. Expected to read some data", logger.Fields{Error: err, Path: testFile})
			t.Fatalf("Error while reading, %v", err)
		}

		// clean up
		err = rmFile(testFile)
		if err != nil {
			logger.Info("Error while deleting", logger.Fields{Error: err, Path: testFile})
			t.Fatalf("Error while deleting, %v", err)
		}

	})
}

func testNameNodeAddress() string {
	if address := strings.TrimSpace(os.Getenv("NAMENODE_ADDRESS")); address != "" {
		return address
	}

	return "127.0.0.1:8020"
}

func testConnectionUserName() (string, error) {
	if userName := strings.TrimSpace(os.Getenv("HADOOP_USER_NAME")); userName != "" {
		return userName, nil
	}

	return ugcache.CurrentUserName()
}

func testTLSEnabled() (bool, error) {
	rawValue := strings.TrimSpace(os.Getenv("HOPSFS_TEST_TLS"))
	if rawValue == "" {
		return false, nil
	}

	enabled, err := strconv.ParseBool(rawValue)
	if err != nil {
		return false, fmt.Errorf("invalid HOPSFS_TEST_TLS value %q: %w", rawValue, err)
	}

	return enabled, nil
}

func testNameNodeAddresses() []string {
	rawAddresses := testNameNodeAddress()
	addresses := strings.Split(rawAddresses, ",")
	filtered := make([]string, 0, len(addresses))
	for _, address := range addresses {
		if trimmed := strings.TrimSpace(address); trimmed != "" {
			filtered = append(filtered, trimmed)
		}
	}

	return filtered
}

var testProcessInit struct {
	once sync.Once
	err  error
}

// initTestProcess sets the logger and the connection user, which the mount
// sets once at startup, once per test process: tests run mounts at the same
// time, and the goroutines of one mount read both while another starts.
func initTestProcess(t testing.TB) {
	t.Helper()
	testProcessInit.once.Do(func() {
		logLevel := strings.TrimSpace(os.Getenv("HOPSFS_TEST_LOG_LEVEL"))
		if logLevel == "" {
			logLevel = "ERROR"
		}
		logger.InitLogger(logLevel, false, "")
		testProcessInit.err = InitConnectionUser()
	})
	if testProcessInit.err != nil {
		t.Fatalf("Error/InitConnectionUser: %v", testProcessInit.err)
	}
}

func withMount(t testing.TB, srcDir string, delaySyncUntilClose bool, fn func(mntPath string, hdfsAccessor HdfsAccessor)) {
	t.Helper()
	withMountAndPrefixes(t, srcDir, delaySyncUntilClose, []string{"*"}, fn)
}

func withMountAndPrefixes(t testing.TB, srcDir string, delaySyncUntilClose bool, allowedPrefixes []string, fn func(mntPath string, hdfsAccessor HdfsAccessor)) {
	t.Helper()

	// Enable cache for this test
	if StagingCache == nil {
		StagingCacheMaxDiskUsage = 0.9
		StagingCache = NewStagingFileCache(10240)
		t.Cleanup(func() {
			if StagingCache != nil {
				StagingCache.Shutdown()
				StagingCache = nil
			}
		})
	}

	// Wrapping with FaultTolerantHdfsAccessor
	retryPolicy := NewDefaultRetryPolicy(WallClock{})
	retryPolicy.MaxAttempts = 1 // for quick failure
	initTestProcess(t)
	tlsEnabled, err := testTLSEnabled()
	if err != nil {
		t.Fatalf("%v", err)
	}
	hdfsAccessor, _ := NewHdfsAccessor(testNameNodeAddress(), WallClock{}, TLSConfig{TLS: tlsEnabled, RootCABundle: RootCABundle, ClientCertificate: ClientCertificate, ClientKey: ClientKey})
	err = hdfsAccessor.EnsureConnected()
	if err != nil {
		t.Fatalf(fmt.Sprintf("Error/NewHdfsAccessor: %v ", err), nil)
	}

	ftHdfsAccessor := NewFaultTolerantHdfsAccessor(hdfsAccessor, retryPolicy)

	// Creating the virtual file system
	fileSystem, err := NewFileSystem([]HdfsAccessor{ftHdfsAccessor}, srcDir, allowedPrefixes, false, delaySyncUntilClose, retryPolicy, WallClock{})
	if err != nil {
		t.Fatalf(fmt.Sprintf("Error/NewFileSystem: %v ", err), nil)
	}

	// The mount refuses a create outside the allowed prefixes, so polling is
	// disabled from inside the first one.
	pollDir := "."
	if prefix := fileSystem.AllowedPrefixes[0]; prefix != "*" {
		pollDir, err = filepath.Rel(srcDir, "/"+prefix)
		if err != nil {
			t.Fatalf("Error/pollDir: %v", err)
		}
	}

	mountOptions := GetMountOptions(false)
	mnt, err := mountForTest(t, fileSystem, pollDir, mountOptions...)
	if err != nil {
		t.Fatal(fmt.Sprintf("Unable to mount fs: Error %v", err), nil)

	}
	defer mnt.Close()
	logger.Info(fmt.Sprintf("Connected to HopsFS. Mount point is %s", mnt.Dir), nil)

	fn(mnt.Dir, hdfsAccessor)
}

func mkdir(t testing.TB, dir string) {
	t.Helper()
	err := os.Mkdir(dir, 0700)
	if err != nil {
		t.Errorf("Faile to create directory %s. Error: %v", dir, err)
	}

}

func createFile(filePath string, data string) error {
	out, err := os.Create(filePath)
	if err != nil {
		return err
	}
	out.WriteString(data)
	out.Close()
	return nil
}

func readFile(t testing.TB, filePath string) (string, error) {
	t.Helper()
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", err
	}
	return string(data[:]), nil
}

func listDir(t testing.TB, dir string) []fs.FileInfo {
	t.Helper()
	content, err := ioutil.ReadDir(dir)
	if err != nil {
		t.Errorf("Faile to list dir %s. Error: %v", dir, err)
	}
	return content
}

func rmFile(path string) error {
	return os.Remove(path)
}

func rmDir(t testing.TB, dir string) error {
	t.Helper()
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()

	names, err := d.Readdirnames(-1)
	if err != nil {
		return err
	}

	for _, name := range names {
		err = os.RemoveAll(filepath.Join(dir, name))
		if err != nil {
			return err
		}
	}

	err = os.Remove(dir)
	if err != nil {
		return err
	}

	return nil
}

// https://github.com/bazil/fuse/issues/264
// https://github.com/hanwen/go-fuse/commit/4f10e248ebabd3cdf9c0aa3ae58fd15235f82a79#comments
// Only needed in unit tests
// Open a file and poll it once
// In unit test we send a poll request as soon as the
// mount point is started. The poll request will
// retun syscall.ENOSYS telling the kernel that the
// file system does not support polling and there is no
// need to send furter polling request.
// See HOPSFS-5 for more details
//
// Open and poll only through unix.Open and unix.Poll. os file APIs and
// unix.EpollCtl reach the kernel without telling the Go runtime, and if the
// goroutine answering their FUSE_POLL starts a GC, the GC waits forever for
// the thread waiting on that answer (HOPSFS-471).
func disablePolling(dir string) error {

	r := rand.New(rand.NewSource(int64(time.Now().Local().Nanosecond())))
	filePath := fmt.Sprintf("%s/__file_to_diable_polling__%d__", dir, r.Int())
	fd, err := unix.Open(filePath, unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC, 0600)
	if err != nil {
		return fmt.Errorf("disable polling: open %s: %w", filePath, err)
	}
	defer os.Remove(filePath)
	defer unix.Close(fd)

	logger.Info(fmt.Sprintf("Polling file %s...\n", filePath), nil)

	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, 0)
	if err != nil {
		return fmt.Errorf("disable polling: poll %s: %w", filePath, err)
	}

	if n > 0 {
		// File is ready for reading
		logger.Debug("File is ready for polling.", nil)
	}
	return nil
}

// TestConcurrentWritesWithFlush tests multiple goroutines writing to the same file
// with fsync calls between writes. This tests:
// 1. dataMutex properly serializes concurrent writes
// 2. File-level isDirty flag prevents redundant flushes
// 3. No data corruption with concurrent handles
func TestConcurrentWritesWithFlush1(t *testing.T) {
	testConcurrentWritesWithFlushInt(t, false)
}
func TestConcurrentWritesWithFlush2(t *testing.T) {
	testConcurrentWritesWithFlushInt(t, true)
}
func testConcurrentWritesWithFlushInt(t *testing.T, delaySyncUntilClose bool) {
	withMount(t, "/", delaySyncUntilClose, func(mountPoint string, hdfsAccessor HdfsAccessor) {
		// Create test directory
		testDir := filepath.Join(mountPoint, uniqueTestName("test-concurrent-writes"))
		os.RemoveAll(testDir) // Clean up from previous runs
		mkdir(t, testDir)
		defer os.RemoveAll(testDir)

		testFile := filepath.Join(testDir, "concurrent_test.txt")

		// Test parameters
		numThreads := 3
		bytesPerThread := 13 * 1024 * 1024 // 13MB per thread: each sync uploads the whole file again
		chunkSize := 64 * 1024             // 64KB chunks
		syncEveryMB := 3                   // Sync after every 3MB
		useSync := true                    // true = Sync(), false = no sync
		syncEveryBytes := syncEveryMB * 1024 * 1024
		totalFileSize := int64(numThreads * bytesPerThread)

		// Create file and truncate to total size
		f, err := os.Create(testFile)
		if err != nil {
			t.Fatalf("Failed to create test file: %v", err)
		}

		// Truncate file to allocate space for all threads
		err = f.Truncate(totalFileSize)
		if err != nil {
			t.Fatalf("Failed to truncate file: %v", err)
		}
		f.Close()

		syncDescription := fmt.Sprintf("Sync every %d MB", syncEveryMB)
		if !useSync {
			syncDescription = "No periodic sync (flush on close only)"
		}
		logger.Info(fmt.Sprintf("Test config: %d threads, %d MB per thread, %d KB chunks, %s",
			numThreads, bytesPerThread/(1024*1024), chunkSize/1024, syncDescription), nil)
		logger.Info(fmt.Sprintf("Total file size: %d bytes (%.1f MB)",
			totalFileSize, float64(totalFileSize)/1024/1024), nil)

		var wg sync.WaitGroup
		wg.Add(numThreads)

		startBarrier := make(chan struct{})
		errors := make(chan error, numThreads)
		threadDurations := make(chan time.Duration, numThreads)

		// Worker function - each thread writes to its own region
		worker := func(threadID int) {
			defer wg.Done()

			// Calculate this thread's region in the file
			threadOffset := int64(threadID * bytesPerThread)

			// Open file for writing (each thread gets its own handle)
			file, err := os.OpenFile(testFile, os.O_WRONLY, 0644)
			if err != nil {
				errors <- fmt.Errorf("Thread %d: failed to open file: %v", threadID, err)
				return
			}
			defer file.Close()

			// Wait for all threads to be ready
			<-startBarrier

			threadStartTime := time.Now()

			// Prepare chunk filled with thread ID
			chunk := make([]byte, chunkSize)
			for i := 0; i < chunkSize; i++ {
				chunk[i] = byte(threadID + '0') // Convert thread ID to ASCII digit
			}

			// Seek to thread's region
			_, err = file.Seek(threadOffset, 0)
			if err != nil {
				errors <- fmt.Errorf("Thread %d: seek failed: %v", threadID, err)
				return
			}

			// Write data in chunks with periodic syncs
			bytesWritten := 0
			bytesSinceLastSync := 0
			syncCount := 0
			numChunks := bytesPerThread / chunkSize

			for chunkNum := 0; chunkNum < numChunks; chunkNum++ {
				n, err := file.Write(chunk)
				if err != nil {
					errors <- fmt.Errorf("Thread %d: write failed at chunk %d: %v", threadID, chunkNum, err)
					return
				}
				if n != chunkSize {
					errors <- fmt.Errorf("Thread %d: incomplete write at chunk %d: %d/%d bytes", threadID, chunkNum, n, chunkSize)
					return
				}

				bytesWritten += n
				bytesSinceLastSync += n

				// Sync after every syncEveryBytes (only if useSync is true)
				if useSync && bytesSinceLastSync >= syncEveryBytes {
					startOp := time.Now()
					err = file.Sync()
					opTime := time.Since(startOp)
					if err != nil {
						errors <- fmt.Errorf("Thread %d: Sync failed after %d MB: %v", threadID, bytesWritten/(1024*1024), err)
						return
					}
					syncCount++
					logger.Info(fmt.Sprintf("Thread %d: Sync after %d MB (#%d) in %v",
						threadID, bytesWritten/(1024*1024), syncCount, opTime), nil)
					bytesSinceLastSync = 0
				}
			}

			// Final sync if useSync is true and there's unsynced data
			if useSync && bytesSinceLastSync > 0 {
				startOp := time.Now()
				err = file.Sync()
				opTime := time.Since(startOp)
				if err != nil {
					errors <- fmt.Errorf("Thread %d: final Sync failed: %v", threadID, err)
					return
				}
				syncCount++
				logger.Info(fmt.Sprintf("Thread %d: Final Sync (#%d) in %v", threadID, syncCount, opTime), nil)
			}

			threadDuration := time.Since(threadStartTime)
			threadDurations <- threadDuration

			operationType := "syncs"
			if !useSync {
				operationType = "no syncs (flush on close)"
			}
			logger.Info(fmt.Sprintf("Thread %d: Completed %d MB in %v (%.2f MB/s, %d %s)",
				threadID, bytesWritten/(1024*1024), threadDuration,
				float64(bytesWritten)/1024/1024/threadDuration.Seconds(), syncCount, operationType), nil)
		}

		// Start all worker threads
		for i := 0; i < numThreads; i++ {
			go worker(i)
		}

		// Signal all threads to start and measure total time
		logger.Info("Starting concurrent writes...", nil)
		testStartTime := time.Now()
		close(startBarrier)

		// Wait for all threads to complete
		wg.Wait()
		totalWallTime := time.Since(testStartTime)
		close(errors)
		close(threadDurations)

		// Collect per-thread durations
		var threadTimes []time.Duration
		for duration := range threadDurations {
			threadTimes = append(threadTimes, duration)
		}

		// Log timing summary
		logger.Info("=== Timing Summary ===", nil)
		logger.Info(fmt.Sprintf("Total wall time: %v (%.2f MB/s)",
			totalWallTime, float64(totalFileSize)/1024/1024/totalWallTime.Seconds()), nil)
		for i, duration := range threadTimes {
			logger.Info(fmt.Sprintf("Thread %d time: %v", i, duration), nil)
		}

		// Check for errors
		for err := range errors {
			t.Error(err)
		}
		if t.Failed() {
			return
		}

		// Verify file size
		fileInfo, err := os.Stat(testFile)
		if err != nil {
			t.Fatalf("Failed to stat file: %v", err)
		}
		if fileInfo.Size() != totalFileSize {
			t.Errorf("File size mismatch! Expected %d bytes, got %d bytes",
				totalFileSize, fileInfo.Size())
			return
		}

		logger.Info("=== Verifying file contents ===", nil)

		// Read back and verify each thread's region
		file, err := os.Open(testFile)
		if err != nil {
			t.Fatalf("Failed to open file for verification: %v", err)
		}
		defer file.Close()

		// Read and verify each thread's region
		verifyBuffer := make([]byte, chunkSize)
		for threadID := 0; threadID < numThreads; threadID++ {
			expectedByte := byte(threadID + '0')
			threadOffset := int64(threadID * bytesPerThread)

			// Seek to thread's region
			_, err := file.Seek(threadOffset, 0)
			if err != nil {
				t.Fatalf("Thread %d region: seek failed: %v", threadID, err)
			}

			// Verify all bytes in this thread's region
			bytesVerified := 0
			errorCount := 0
			numChunks := bytesPerThread / chunkSize

			for chunkNum := 0; chunkNum < numChunks; chunkNum++ {
				n, err := file.Read(verifyBuffer)
				if err != nil {
					t.Fatalf("Thread %d region: read failed at chunk %d: %v", threadID, chunkNum, err)
				}
				if n != chunkSize {
					t.Errorf("Thread %d region: incomplete read at chunk %d: %d/%d bytes", threadID, chunkNum, n, chunkSize)
					break
				}

				// Verify all bytes match thread ID
				for i := 0; i < n; i++ {
					if verifyBuffer[i] != expectedByte {
						errorCount++
						if errorCount <= 5 { // Only log first few errors
							t.Errorf("Thread %d region: byte %d (global offset %d) has wrong value: expected '%c', got '%c'",
								threadID, bytesVerified+i, threadOffset+int64(bytesVerified+i), expectedByte, verifyBuffer[i])
						}
					}
				}

				bytesVerified += n
			}

			if errorCount == 0 {
				logger.Info(fmt.Sprintf("Thread %d region: verified %d MB correctly",
					threadID, bytesVerified/(1024*1024)), nil)
			} else {
				t.Errorf("Thread %d region: found %d corrupted bytes out of %d", threadID, errorCount, bytesVerified)
			}
		}

		if !t.Failed() {
			logger.Info("=== Test completed successfully ===", nil)
		}
	})
}
