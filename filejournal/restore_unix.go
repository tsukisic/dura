//go:build unix

package filejournal

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func syncDir(dir string) error {
	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	return syncAndCloseDir(f)
}

func syncRootDir(root *os.Root) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	return syncAndCloseDir(f)
}

func syncAndCloseDir(f *os.File) error {
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil && (errors.Is(syncErr, syscall.EINVAL) || errors.Is(syncErr, syscall.EBADF) || errors.Is(syncErr, syscall.EROFS) || errors.Is(syncErr, syscall.ENOTSUP)) {
		return closeErr
	}
	return errors.Join(syncErr, closeErr)
}

func openFileNoFollow(root *os.Root, path string) (*os.File, error) {
	flags := os.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	if root != nil {
		return root.OpenFile(path, flags, 0)
	}
	return os.OpenFile(path, flags, 0)
}

// openChildRootNoFollow opens child directory seg under parent without following
// symlinks: first opens seg with O_NOFOLLOW to reject symlinks atomically at the
// kernel boundary, then binds an *os.Root child handle and verifies os.SameFile.
func openChildRootNoFollow(parent *os.Root, seg string) (*os.Root, error) {
	f, err := parent.OpenFile(seg, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("filejournal: open parent segment %q no-follow: %w", seg, err)
	}
	defer func() { _ = f.Close() }()
	fInfo, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fInfo.IsDir() {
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
	if !os.SameFile(fInfo, childInfo) {
		_ = child.Close()
		return nil, fmt.Errorf("filejournal: parent segment %q changed during traversal", seg)
	}
	return child, nil
}
