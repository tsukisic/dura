package memoryhost

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/memory"
)

func TestOpenReleasesWriterLockOnEngineError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := Open(t.Context(), dir, Options{})
	var syntaxErr *json.SyntaxError
	if host != nil || !errors.As(err, &syntaxErr) {
		t.Fatalf("Open with invalid config = %v, %v", host, err)
	}
	lock, err := memory.AcquireWriterLock(dir)
	if err != nil {
		t.Fatalf("Open leaked its writer lock: %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
}
