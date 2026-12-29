//go:build windows

package durable

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func lockOwnerFile(f *os.File) error {
	var overlapped windows.Overlapped
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
}

func ownerLockInterrupted(error) bool { return false }

func ownerLockContended(err error) bool {
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

func fileLinkCount(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return 0, err
	}
	return uint64(info.NumberOfLinks), nil
}

// Windows cannot unlink an open lock file with the share mode Go uses, so the
// handle is closed first and the lock file is removed afterwards.
func releaseOwnerFile(owner *os.File) error {
	closeErr := owner.Close()
	removeErr := os.Remove(owner.Name())
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(removeErr, closeErr)
}
