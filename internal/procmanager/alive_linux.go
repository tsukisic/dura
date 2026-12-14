package procmanager

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// Orphaned zombies can stay in the group indefinitely under a non-reaping PID 1.
func groupAlive(pid int) bool {
	if syscall.Kill(-pid, 0) != nil {
		return false
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return true
	}
	group := strconv.Itoa(pid)
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		stat, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if err != nil {
			continue
		}
		line := string(stat)
		end := strings.LastIndexByte(line, ')')
		if end == -1 {
			continue
		}
		fields := strings.Fields(line[end+1:])
		if len(fields) >= 3 && fields[2] == group && fields[0] != "Z" && fields[0] != "X" {
			return true
		}
	}
	return false
}
