//go:build unix

package codingtools

import (
	"errors"
	"os"
	"syscall"
)

func syncDir(dir string) error {
	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY, 0)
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
