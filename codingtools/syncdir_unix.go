//go:build unix

package codingtools

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func syncRootDir(root *os.Root) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil && (errors.Is(syncErr, syscall.EINVAL) || errors.Is(syncErr, syscall.EBADF) || errors.Is(syncErr, syscall.EROFS) || errors.Is(syncErr, syscall.ENOTSUP)) {
		return closeErr
	}
	return errors.Join(syncErr, closeErr)
}

func openChildRootNoFollow(parent *os.Root, seg string) (*os.Root, error) {
	f, err := parent.OpenFile(seg, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open parent directory %q no-follow: %w", seg, err)
	}
	defer func() { _ = f.Close() }()
	fInfo, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fInfo.IsDir() {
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
	if !os.SameFile(fInfo, childInfo) {
		_ = child.Close()
		return nil, fmt.Errorf("parent directory %q changed during traversal", seg)
	}
	return child, nil
}

func openFileNoFollow(parent *os.Root, name string, flags int) (*os.File, error) {
	return parent.OpenFile(name, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
}
