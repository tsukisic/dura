//go:build !unix

package codingtools

import (
	"fmt"
	"os"
)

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
		return nil, fmt.Errorf("refusing symlink parent directory %q", seg)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("parent path component %q is not a directory", seg)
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
		return nil, fmt.Errorf("parent directory %q changed during traversal", seg)
	}
	return child, nil
}

func openFileNoFollow(parent *os.Root, name string, flags int) (*os.File, error) {
	info, err := parent.Lstat(name)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("refusing symlink file %q", name)
	}
	return parent.OpenFile(name, flags, 0)
}
