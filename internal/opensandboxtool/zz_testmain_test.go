package opensandboxtool

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestMain(m *testing.M) {
	if existing := os.Getenv("DURA_TEST_ISOLATED_HOME"); existing != "" {
		if _, statErr := os.Stat(existing); statErr == nil {
			_ = os.Setenv("HOME", filepath.Join(existing, "home"))
			_ = os.Setenv("DURA_DATA_DIR", filepath.Join(existing, "data"))
			_ = os.Setenv("DURA_MEMORY_DIR", filepath.Join(existing, "memory"))
			os.Exit(m.Run())
		}
	}
	root, err := os.MkdirTemp("", "dura-opensandbox-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp root: %v\n", err)
		os.Exit(1)
	}
	home := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "memory")
	for _, dir := range []string{home, dataDir, memDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
			_ = os.RemoveAll(root)
			os.Exit(1)
		}
	}
	_ = os.Setenv("DURA_TEST_ISOLATED_HOME", root)
	_ = os.Setenv("HOME", home)
	_ = os.Setenv("DURA_DATA_DIR", dataDir)
	_ = os.Setenv("DURA_MEMORY_DIR", memDir)
	code := m.Run()
	_ = os.RemoveAll(root)
	os.Exit(code)
}
