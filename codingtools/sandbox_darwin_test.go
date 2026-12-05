//go:build darwin

package codingtools

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMacOSSeatbeltRealSandbox(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}

	// Setup workspace files:
	// - existing .env (DenyWrite: readable, not writable/replaceable)
	// - missing .git/hooks (DenyWrite: creating missing ancestor + hook file denied)
	// - existing secret.txt & secret_dir (DenyRead: unreadable)
	// - existing session.sqlite & journal_dir (ProtectedPaths: unreadable & unwritable)
	// - dangling symlink pointing to .env
	// - path with quotes and backslash
	envFile := filepath.Join(canonRoot, ".env")
	if err := os.WriteFile(envFile, []byte("ENV_SECRET=123\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	secretFile := filepath.Join(canonRoot, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("DO_NOT_READ\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	secretDir := filepath.Join(canonRoot, "secret_dir")
	if err := os.MkdirAll(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "k.txt"), []byte("DIR_SECRET\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	protDB := filepath.Join(canonRoot, "session.sqlite")
	if err := os.WriteFile(protDB, []byte("DB_BYTES\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	protDir := filepath.Join(canonRoot, "journal_dir")
	if err := os.MkdirAll(protDir, 0o755); err != nil {
		t.Fatal(err)
	}
	danglingTarget := filepath.Join(canonRoot, ".gopi", "missing.conf")
	danglingLink := filepath.Join(canonRoot, "dangling_gopi_link")
	if err := os.Symlink(danglingTarget, danglingLink); err != nil {
		t.Fatal(err)
	}
	weirdDir := filepath.Join(canonRoot, `weird "quote"\dir`)
	if err := os.MkdirAll(weirdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	weirdDeny := filepath.Join(weirdDir, "locked.txt")
	if err := os.WriteFile(weirdDeny, []byte("LOCKED\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	policy := SandboxPolicy{
		Root:                   canonRoot,
		WritableRoots:          []string{canonRoot, os.TempDir()},
		DenyWrite:              []string{envFile, filepath.Join(canonRoot, ".git", "hooks"), filepath.Join(canonRoot, ".gopi"), weirdDeny},
		DenyRead:               []string{secretFile, secretDir},
		ProtectedPaths:         []string{protDB, protDir},
		AllowNetwork:           false,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatalf("NewOSSandboxRunner: %v", err)
	}
	defer runner.Close()
	if runner.Kind() != "seatbelt" {
		t.Fatalf("Kind() = %q, want seatbelt", runner.Kind())
	}

	run := func(cmd string) CommandResult {
		t.Helper()
		res, err := runner.Run(ctx, canonRoot, cmd, 10*time.Second, nil)
		if err != nil {
			t.Fatalf("runner.Run(%q) unexpected error: %v", cmd, err)
		}
		return res
	}

	// 1. Normal workspace file write succeeds.
	res := run(`echo "hello seatbelt" > normal.txt && cat normal.txt`)
	if res.ExitCode != 0 || !strings.Contains(res.Output, "hello seatbelt") {
		t.Fatalf("normal write failed: code=%d out=%q", res.ExitCode, res.Output)
	}

	// 2. DenyWrite existing .env: readable, write denied, rename replacement denied.
	res = run(`cat .env`)
	if res.ExitCode != 0 || !strings.Contains(res.Output, "ENV_SECRET=123") {
		t.Fatalf("expected existing DenyWrite .env to be readable: code=%d out=%q", res.ExitCode, res.Output)
	}
	res = run(`echo "pwn" > .env`)
	if res.ExitCode == 0 {
		t.Fatalf("writing to DenyWrite .env must fail, got exit 0")
	}
	res = run(`echo "replacement" > tmp_env && mv tmp_env .env`)
	if res.ExitCode == 0 {
		t.Fatalf("rename replacement over DenyWrite .env must fail, got exit 0")
	}
	envAfter, _ := os.ReadFile(envFile)
	if string(envAfter) != "ENV_SECRET=123\n" {
		t.Fatalf(".env was mutated: %q", envAfter)
	}

	// 3. Missing ancestor DenyWrite (.git/hooks does not exist yet): creation denied!
	res = run(`mkdir -p .git/hooks && echo "evil" > .git/hooks/pre-commit`)
	if res.ExitCode == 0 {
		t.Fatalf("creating missing DenyWrite .git/hooks must fail, got exit 0")
	}
	if _, err := os.Stat(filepath.Join(canonRoot, ".git", "hooks", "pre-commit")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing DenyWrite target was created!")
	}

	// 4. Dangling symlink pointing into missing DenyWrite (.gopi/missing.conf): write denied!
	res = run(`mkdir -p .gopi && echo "x" > dangling_gopi_link`)
	if res.ExitCode == 0 {
		t.Fatalf("writing via dangling symlink into .gopi must fail, got exit 0")
	}

	// 5. Quoted & backslash path protected by escapeSBPLString!
	res = run(`echo "hack" > 'weird "quote"\dir/locked.txt'`)
	if res.ExitCode == 0 {
		t.Fatalf("writing to quoted/backslash DenyWrite path must fail, got exit 0")
	}

	// 6. DenyRead: reading secret file and secret dir denied.
	res = run(`cat secret.txt`)
	if res.ExitCode == 0 || strings.Contains(res.Output, "DO_NOT_READ") {
		t.Fatalf("DenyRead file must be unreadable: code=%d out=%q", res.ExitCode, res.Output)
	}
	res = run(`cat secret_dir/k.txt`)
	if res.ExitCode == 0 || strings.Contains(res.Output, "DIR_SECRET") {
		t.Fatalf("DenyRead dir child must be unreadable: code=%d out=%q", res.ExitCode, res.Output)
	}

	// 7. ProtectedPaths: BOTH read and write denied!
	res = run(`cat session.sqlite`)
	if res.ExitCode == 0 || strings.Contains(res.Output, "DB_BYTES") {
		t.Fatalf("ProtectedPaths file must be unreadable: code=%d out=%q", res.ExitCode, res.Output)
	}
	res = run(`echo "corrupt" > session.sqlite`)
	if res.ExitCode == 0 {
		t.Fatalf("ProtectedPaths file must be unwritable, got exit 0")
	}
	res = run(`echo "x" > journal_dir/new.snap`)
	if res.ExitCode == 0 {
		t.Fatalf("ProtectedPaths dir must be unwritable, got exit 0")
	}

	// 8. Network blocked when AllowNetwork: false.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "NETWORK_REACHED")
	}))
	defer srv.Close()
	netCmd := fmt.Sprintf(`python3 -c 'import urllib.request; print(urllib.request.urlopen(%q, timeout=2).read().decode())'`, srv.URL)
	res = run(netCmd)
	if res.ExitCode == 0 || strings.Contains(res.Output, "NETWORK_REACHED") {
		t.Fatalf("network should be blocked in Seatbelt sandbox: code=%d out=%q", res.ExitCode, res.Output)
	}

	// 9. Missing sandbox-exec binary fails closed with ErrSandboxUnavailable.
	if _, err := newSeatbeltRunner(norm, "/nonexistent/path/sandbox-exec"); !errors.Is(err, ErrSandboxUnavailable) {
		t.Fatalf("missing sandbox-exec must return ErrSandboxUnavailable, got %v", err)
	}
}
