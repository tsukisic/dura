//go:build unix

package opensandboxtool

import (
	"errors"
	"os"
	"syscall"
)

// checkNotHardLinked rejects regular files with more than one directory entry
// so hard links cannot bypass sensitive-path or workspace-boundary upload checks.
func checkNotHardLinked(info os.FileInfo) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return errors.New("unable to verify file link count")
	}
	if uint64(st.Nlink) > 1 {
		return errors.New("hard-linked files cannot be uploaded")
	}
	return nil
}
