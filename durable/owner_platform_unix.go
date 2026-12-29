//go:build !windows

package durable

import (
	"errors"
	"os"
	"syscall"
)

func lockOwnerFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

func ownerLockInterrupted(err error) bool { return errors.Is(err, syscall.EINTR) }

func ownerLockContended(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func fileLinkCount(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return 0, errors.New("durable: unsupported stat representation")
	}
	return uint64(stat.Nlink), nil
}

// releaseOwnerFile unlinks the lock file while still holding the lock so a
// replacement opener can never observe a stale path between remove and close.
func releaseOwnerFile(owner *os.File) error {
	var removeErr error
	opened, statErr := owner.Stat()
	current, pathErr := os.Stat(owner.Name())
	if statErr == nil && pathErr == nil && os.SameFile(opened, current) {
		if err := os.Remove(owner.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
		}
	}
	return errors.Join(removeErr, owner.Close())
}
