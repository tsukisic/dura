package daemon_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/daemon"
)

func TestBuildToolCatalogTempJournalErrorPropagates(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	badTmp := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(badTmp, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", badTmp)

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:           dirTestProvider{},
		Model:              "test-model",
		HomeDir:            t.TempDir(),
		DefaultSandboxMode: "danger-full-access",
	})
	_, closer, err := factory.BuildToolCatalog(context.Background(), daemon.SessionOpenParams{
		SessionID:  "s-fp-err",
		CWD:        workDir,
		JournalDir: filepath.Join(workDir, "journal"),
		ExecMode:   "danger-full-access",
		Model:      "test-model",
	})
	if closer != nil {
		_ = closer()
	}
	if err == nil {
		t.Fatalf("expected BuildToolCatalog to fail when temp fingerprint journal cannot be created")
	}
	if !strings.Contains(err.Error(), "temp fingerprint journal") {
		t.Fatalf("unexpected error: %v", err)
	}
}
