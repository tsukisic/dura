//go:build unix

package filejournal

import (
	"fmt"
	"os"
	"syscall"
)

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
