package sdk

import (
	"os"
	"path/filepath"
	"strings"
)

// ResolvePath resolves path relative to cwd using Dura's standard host path
// rules (stripping leading @, normalizing Unicode spaces, and expanding ~/ home
// paths).
func ResolvePath(cwd, path string) string {
	path = strings.TrimPrefix(path, "@")
	path = strings.Map(func(r rune) rune {
		if r == '\u00a0' || r >= '\u2000' && r <= '\u200a' || r == '\u202f' || r == '\u205f' || r == '\u3000' {
			return ' '
		}
		return r
	}, path)
	if path == "~" || strings.HasPrefix(path, "~"+string(filepath.Separator)) {
		if home, err := os.UserHomeDir(); err == nil {
			path = filepath.Join(home, path[1:])
		}
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(cwd, path)
}
