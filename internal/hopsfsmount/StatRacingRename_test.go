// Copyright (c) Hopsworks AB. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package hopsfsmount

import (
	"os"
	"syscall"
	"testing"

	"bazil.org/fuse"
	"github.com/colinmarc/hdfs/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
)

// statDuringRename runs stat while the rename of oldPath is out: the namenode
// has applied the rename and the mount has not recorded it yet.
func statDuringRename(connector *MockHdfsAccessor, oldPath, newPath string, stat func()) {
	connector.EXPECT().Rename2(oldPath, newPath, gomock.Any()).DoAndReturn(func(string, string, hdfs.RenameOptions) error {
		stat()
		return nil
	})
}

// renameDuringStat answers the stat of oldPath only once rename has run to
// completion: the stat reached the namenode before the rename, and the
// rename recorded the node's new name before the stat's answer came back.
func renameDuringStat(t *testing.T, connector *MockHdfsAccessor, oldPath string, answer Attrs, err error, rename func() error) {
	connector.EXPECT().Stat(oldPath).DoAndReturn(func(string) (Attrs, error) {
		assert.Nil(t, rename())
		return answer, err
	})
}

func TestStatRacingARenameKeepsTheNewName(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	connector.EXPECT().Rename2("/f", "/g", gomock.Any()).Return(nil)
	renameDuringStat(t, connector, "/f", Attrs{Name: "f", Mode: 0644, Size: 5}, nil, func() error {
		return root.Rename(nil, &fuse.RenameRequest{OldName: "f", NewName: "g"}, root)
	})
	var attr fuse.Attr
	assert.Nil(t, file.Attr(nil, &attr))

	assert.Equal(t, "/g", file.AbsolutePath())
	assert.Equal(t, file, root.getChildInode("test", "g"))
}

func TestStatRacingARenameAcrossDirectoriesKeepsTheNewParent(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	d1 := root.addOrUpdateChildInodeAttrs("test", "d1", Attrs{Name: "d1", Mode: os.ModeDir | 0755}).(*DirINode)
	d2 := root.addOrUpdateChildInodeAttrs("test", "d2", Attrs{Name: "d2", Mode: os.ModeDir | 0755}).(*DirINode)
	file := d1.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	connector.EXPECT().Rename2("/d1/f", "/d2/g", gomock.Any()).Return(nil)
	renameDuringStat(t, connector, "/d1/f", Attrs{Name: "f", Mode: 0644, Size: 5}, nil, func() error {
		return d1.Rename(nil, &fuse.RenameRequest{OldName: "f", NewName: "g"}, d2)
	})
	var attr fuse.Attr
	assert.Nil(t, file.Attr(nil, &attr))

	assert.Equal(t, "/d2/g", file.AbsolutePath())
	assert.Equal(t, file, d2.getChildInode("test", "g"))
}

// A directory's name is part of the path of everything below it.
func TestStatRacingARenameOfADirectoryKeepsThePathsBelowIt(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	dir := root.addOrUpdateChildInodeAttrs("test", "s", Attrs{Name: "s", Mode: os.ModeDir | 0755}).(*DirINode)
	file := dir.addOrUpdateChildInodeAttrs("test", "x", Attrs{Name: "x", Mode: 0644}).(*FileINode)

	connector.EXPECT().Rename2("/s", "/s2", gomock.Any()).Return(nil)
	renameDuringStat(t, connector, "/s", Attrs{Name: "s", Mode: os.ModeDir | 0755}, nil, func() error {
		return root.Rename(nil, &fuse.RenameRequest{OldName: "s", NewName: "s2"}, root)
	})
	var attr fuse.Attr
	assert.Nil(t, dir.Attr(nil, &attr))

	assert.Equal(t, "/s2", dir.AbsolutePath())
	assert.Equal(t, "/s2/x", file.AbsolutePath())
}

// With the old name, the open would read whatever has taken that name since,
// and the flush, which uploads by removing the file's path and creating it
// again, would replace it, leaving the renamed file's content as it was. The
// strict mock fails any call on /f. The file is opened after the race: with a
// writable handle open, Attr answers from the staging file and stats nothing.
func TestOpenAndFlushAfterAStatRacedARenameUseTheNewPath(t *testing.T) {
	mockCtrl, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	connector.EXPECT().Rename2("/f", "/g", gomock.Any()).Return(nil)
	renameDuringStat(t, connector, "/f", Attrs{Name: "f", Mode: 0644, Size: 5}, nil, func() error {
		return root.Rename(nil, &fuse.RenameRequest{OldName: "f", NewName: "g"}, root)
	})
	var attr fuse.Attr
	assert.Nil(t, file.Attr(nil, &attr))

	handle := openForWrite(t, connector, file, "/g")
	expectUpload(mockCtrl, connector, "/g", nil)
	assert.Nil(t, handle.Flush(nil, nil))
	assert.Nil(t, handle.Release(nil, nil))
}

// A rename can file another node under the old name while the stat is out;
// a failed stat takes only its own node out of the directory.
func TestFailedStatLeavesANodeMadeUnderItsNameSince(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)
	root.removeChildIfSame("f", file)
	other := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 7})

	connector.EXPECT().Stat("/f").Return(Attrs{}, syscall.ENOENT)
	var attr fuse.Attr
	assert.Equal(t, syscall.ENOENT, file.Attr(nil, &attr))

	assert.Equal(t, other, root.getChildInode("test", "f"))
}

// The namenode has moved /d when the stat of /d/f reaches it, and the mount
// has not recorded the rename yet. The ENOENT is about the old path: that
// getattr fails, and the moved directory does not record f as absent, so the
// next lookup asks the namenode.
func TestFailedStatWhileItsDirectoryIsRenamedRecordsNothingAbsent(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	dir := root.addOrUpdateChildInodeAttrs("test", "d", Attrs{Name: "d", Mode: os.ModeDir | 0755}).(*DirINode)
	file := dir.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	connector.EXPECT().Stat("/d/f").Return(Attrs{}, syscall.ENOENT)
	statDuringRename(connector, "/d", "/d2", func() {
		var attr fuse.Attr
		assert.Equal(t, syscall.ENOENT, file.Attr(nil, &attr))
	})
	assert.Nil(t, root.Rename(nil, &fuse.RenameRequest{OldName: "d", NewName: "d2"}, root))

	assert.False(t, dir.checkNegativeCache("test", "f"))
	connector.EXPECT().Stat("/d2/f").Return(Attrs{Name: "f", Mode: 0644, Size: 5}, nil)
	node, err := dir.Lookup(nil, "f")
	assert.Nil(t, err)
	assert.NotNil(t, node)
}

// A rename and its reversal leave the path as it was; an ENOENT the namenode
// gave while the file was g does not record f as absent.
func TestFailedStatSpanningARenameAndItsReversalRecordsNothingAbsent(t *testing.T) {
	_, connector, root := newMockedFileSystem(t)
	file := root.addOrUpdateChildInodeAttrs("test", "f", Attrs{Name: "f", Mode: 0644, Size: 5}).(*FileINode)

	connector.EXPECT().Rename2("/f", "/g", gomock.Any()).Return(nil)
	connector.EXPECT().Rename2("/g", "/f", gomock.Any()).Return(nil)
	renameDuringStat(t, connector, "/f", Attrs{}, syscall.ENOENT, func() error {
		if err := root.Rename(nil, &fuse.RenameRequest{OldName: "f", NewName: "g"}, root); err != nil {
			return err
		}
		return root.Rename(nil, &fuse.RenameRequest{OldName: "g", NewName: "f"}, root)
	})
	var attr fuse.Attr
	assert.Equal(t, syscall.ENOENT, file.Attr(nil, &attr))

	assert.False(t, root.checkNegativeCache("test", "f"))
}
