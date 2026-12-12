package memoryhost

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/memory"
)

func TestHostStatusSnapshotHonorsCanceledContext(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	host, err := Open(t.Context(), t.TempDir(), Options{MemoryDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := host.Close(); err != nil {
			t.Error(err)
		}
	})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := host.StatusSnapshot(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("StatusSnapshot(canceled) = %v, want context.Canceled", err)
	}
}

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
