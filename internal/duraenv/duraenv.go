// Package duraenv contains the pure-stdlib environment and version defaults
// shared by the standalone Dura binaries without pulling in runtime packages.
package duraenv

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
)

// BuildVersion returns the module build version, or "devel" for local builds.
func BuildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "devel"
}

// DefaultDataDir resolves DURA_DATA_DIR or the platform configuration directory.
func DefaultDataDir() (string, error) {
	if dir := strings.TrimSpace(os.Getenv("DURA_DATA_DIR")); dir != "" {
		return dir, nil
	}
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "dura"), nil
}

// DefaultACPSocketPath returns <dataDir>/acp.sock.
func DefaultACPSocketPath(dataDir string) string {
	return filepath.Join(dataDir, "acp.sock")
}
