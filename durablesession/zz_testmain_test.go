package durablesession

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestMain(m *testing.M) {
	root, err := os.MkdirTemp("", "dura-durablesession-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp root: %v\n", err)
		os.Exit(1)
	}
	home := filepath.Join(root, "home")
	for _, dir := range []string{home, filepath.Join(root, "data"), filepath.Join(root, "memory")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
			os.RemoveAll(root)
			os.Exit(1)
		}
	}
	_ = os.Setenv("HOME", home)
	code := m.Run()
	_ = os.RemoveAll(root)
	os.Exit(code)
}
