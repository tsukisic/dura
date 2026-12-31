package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestResolveGatewayTokenHonorsContextCancellation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := resolveGatewayToken(canceledCtx, dir, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolveGatewayToken(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(DefaultGatewayTokenPath(dir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gateway.token should not exist after canceled resolveGatewayToken: stat err = %v", err)
	}

	target := filepath.Join(dir, "nested", "token.file")
	if err := writeFileAtomic0600(canceledCtx, target, []byte("secret\n")); !errors.Is(err, context.Canceled) {
		t.Fatalf("writeFileAtomic0600(canceled) err = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target file should not exist after canceled writeFileAtomic0600: stat err = %v", err)
	}
}
