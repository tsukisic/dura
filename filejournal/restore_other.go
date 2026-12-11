//go:build !unix

package filejournal

import (
	"errors"
	"fmt"
	"os"
)

func openFileNoFollow(root *os.Root, path string) (*os.File, error) {
	lstat, open := os.Lstat, os.Open
	if root != nil {
		lstat, open = root.Lstat, root.Open
	}
	info, err := lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("filejournal: refusing to read non-regular file %q", path)
	}
	file, err := open(path)
	if err != nil {
		return nil, err
	}
	current, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !os.SameFile(info, current) {
		return nil, errors.Join(fmt.Errorf("filejournal: target %q changed during open", path), file.Close())
	}
	return file, nil
}

func syncDir(dir string) error {
	// Non-Unix platforms (e.g. Windows) do not support FlushFileBuffers on
	// directory handles opened via os.Open; verify the directory and close it.
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return f.Close()
}

func syncRootDir(root *os.Root) error {
	// Non-Unix platforms (e.g. Windows) do not support FlushFileBuffers on
	// directory handles opened via os.Root.Open; verify the handle and close it.
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	return f.Close()
}

func openChildRootNoFollow(parent *os.Root, seg string) (*os.Root, error) {
	info, err := parent.Lstat(seg)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("filejournal: refusing symlink parent segment %q", seg)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("filejournal: parent segment %q is not a directory", seg)
	}
	child, err := parent.OpenRoot(seg)
	if err != nil {
		return nil, err
	}
	childInfo, err := child.Lstat(".")
	if err != nil {
		_ = child.Close()
		return nil, err
	}
	if !os.SameFile(info, childInfo) {
		_ = child.Close()
		return nil, fmt.Errorf("filejournal: parent segment %q changed during traversal", seg)
	}
	return child, nil
}
