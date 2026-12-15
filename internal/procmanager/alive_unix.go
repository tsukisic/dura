//go:build unix && !linux

package procmanager

import "syscall"

func groupAlive(pid int) bool {
	return syscall.Kill(-pid, 0) == nil
}
