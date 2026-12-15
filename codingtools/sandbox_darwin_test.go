//go:build darwin

package codingtools

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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
	danglingTarget := filepath.Join(canonRoot, ".dura", "missing.conf")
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
		DenyWrite:              []string{envFile, filepath.Join(canonRoot, ".git", "hooks"), filepath.Join(canonRoot, ".dura"), weirdDeny},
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

	// 4. Dangling symlink pointing into missing DenyWrite (.dura/missing.conf): write denied!
	res = run(`mkdir -p .dura && echo "x" > dangling_gopi_link`)
	if res.ExitCode == 0 {
		t.Fatalf("writing via dangling symlink into .dura must fail, got exit 0")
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

func TestMacOSSeatbeltAllowNetworkIPOnlyBlocksUnixSocket(t *testing.T) {
	ctx := context.Background()
	// Use a short /tmp dir so Unix socket path stays well below sun_path limit (104 bytes on macOS).
	root, err := os.MkdirTemp("/tmp", "dura-sbx-net-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}

	// Listen on a real Unix domain socket INSIDE the writable workspace root!
	sockPath := filepath.Join(canonRoot, "durad.sock")
	unixLis, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen unix %s: %v", sockPath, err)
	}
	defer unixLis.Close()
	go func() {
		for {
			c, err := unixLis.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("UNIX_LEAKED"))
			_ = c.Close()
		}
	}()

	// Listen on a real loopback HTTP server for IP connectivity verification.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "TCP_IP_OK")
	}))
	defer srv.Close()

	policy := WorkspaceWriteSandboxPolicy(canonRoot, true, nil)
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatalf("NewOSSandboxRunner: %v", err)
	}
	defer runner.Close()

	// 1. Loopback TCP outbound AND bind/listen/accept inside sandbox MUST succeed.
	tcpCmd := fmt.Sprintf(`python3 -c '
import socket, urllib.request
body = urllib.request.urlopen(%q, timeout=2).read().decode()
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
s.listen(1)
port = s.getsockname()[1]
c = socket.create_connection(("127.0.0.1", port), timeout=2)
conn, _ = s.accept()
c.sendall(b"ping")
got = conn.recv(16).decode()
conn.close(); c.close(); s.close()
print(body, got)
'`, srv.URL)
	res, err := runner.Run(ctx, canonRoot, tcpCmd, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("tcp command error: %v", err)
	}
	if res.ExitCode != 0 || !strings.Contains(res.Output, "TCP_IP_OK ping") {
		t.Fatalf("expected IP outbound + loopback bind/connect to succeed under AllowNetwork:true, got code=%d out=%q", res.ExitCode, res.Output)
	}

	// 2. Connecting to AF_UNIX socket (even inside the writable workspace!) MUST fail with EPERM!
	unixCmd := fmt.Sprintf(`python3 -c '
import errno, socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
try:
    s.connect(%q)
    print("UNEXPECTED_CONNECT:", s.recv(32))
    sys.exit(0)
except OSError as e:
    print("ERRNO:", e.errno, errno.errorcode.get(e.errno, ""))
    sys.exit(42 if e.errno == errno.EPERM else 99)
'`, sockPath)
	res, err = runner.Run(ctx, canonRoot, unixCmd, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("unix socket command error: %v", err)
	}
	if res.ExitCode != 42 || strings.Contains(res.Output, "UNIX_LEAKED") || !strings.Contains(res.Output, "EPERM") {
		t.Fatalf("expected AF_UNIX connect inside writable workspace to fail with EPERM (exit 42), got code=%d out=%q", res.ExitCode, res.Output)
	}
}

func TestMacOSSeatbeltNonInteractiveEnvPropagation(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
	unsetEnvForTest(t, "GIT_SSH_COMMAND")
	unsetEnvForTest(t, "GIT_SSH")
	unsetEnvForTest(t, "GCM_INTERACTIVE")
	t.Setenv("DURA_SEATBELT_KEEP", "seatbelt-preserved")

	norm, err := NormalizeSandboxPolicy(SandboxPolicy{
		Root:          canonRoot,
		WritableRoots: []string{canonRoot},
		AllowFallback: false,
	})
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatalf("NewOSSandboxRunner: %v", err)
	}
	defer func() {
		if closeErr := runner.Close(); closeErr != nil {
			t.Errorf("close runner: %v", closeErr)
		}
	}()

	res, err := runner.Run(ctx, canonRoot, `printf '%s|%s|%s|%s|%s\n' "$DURA_SEATBELT_KEEP" "$GIT_TERMINAL_PROMPT" "$GCM_INTERACTIVE" "$GIT_SSH_COMMAND" "${PATH:+has_path}"`, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("runner.Run: %v", err)
	}
	want := "seatbelt-preserved|0|never|" + defaultGitSSHCommand + "|has_path"
	if res.ExitCode != 0 || strings.TrimSpace(res.Output) != want {
		t.Fatalf("seatbelt env = code=%d out=%q, want %q", res.ExitCode, res.Output, want)
	}

	t.Setenv("GIT_TERMINAL_PROMPT", "1")
	res, err = runner.Run(ctx, canonRoot, `printf '%s\n' "$GIT_TERMINAL_PROMPT"`, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("runner.Run with override: %v", err)
	}
	if res.ExitCode != 0 || strings.TrimSpace(res.Output) != "1" {
		t.Fatalf("seatbelt env override = code=%d out=%q, want 1", res.ExitCode, res.Output)
	}

	t.Setenv("GIT_SSH", "/custom/seatbelt-ssh")
	res, err = runner.Run(ctx, canonRoot, `printf '%s|%s\n' "$GIT_SSH" "${GIT_SSH_COMMAND-UNSET}"`, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("runner.Run with GIT_SSH: %v", err)
	}
	if res.ExitCode != 0 || strings.TrimSpace(res.Output) != "/custom/seatbelt-ssh|UNSET" {
		t.Fatalf("seatbelt GIT_SSH override = code=%d out=%q, want /custom/seatbelt-ssh|UNSET", res.ExitCode, res.Output)
	}
}

func TestMacOSSeatbeltDefaultDenyReadProtectsDuraState(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	canonHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	duraHome := filepath.Join(canonHome, ".dura")
	dataDir := filepath.Join(canonHome, "Library", "Application Support", "dura")
	t.Setenv("HOME", canonHome)
	t.Setenv("DURA_HOME", duraHome)
	t.Setenv("DURA_DATA_DIR", dataDir)

	mustWrite := func(p, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	modelsPath := filepath.Join(duraHome, "models.json")
	sessionFile := filepath.Join(duraHome, "sessions", "s1.sqlite")
	journalFile := filepath.Join(duraHome, "journals", "j1.snap")
	daemonDB := filepath.Join(dataDir, "daemon.db")
	settingsPath := filepath.Join(duraHome, "settings.json")
	agentsPath := filepath.Join(duraHome, "AGENTS.md")
	skillPath := filepath.Join(duraHome, "skills", "demo", "SKILL.md")

	mustWrite(modelsPath, `{"apiKey":"SECRET_MODEL_KEY"}`)
	mustWrite(sessionFile, "SECRET_SESSION_DATA")
	mustWrite(journalFile, "SECRET_JOURNAL_DATA")
	mustWrite(daemonDB, "SECRET_DAEMON_DB")
	mustWrite(settingsPath, `{"theme":"ok-settings"}`)
	mustWrite(agentsPath, "READABLE_AGENTS_MD")
	mustWrite(skillPath, "READABLE_SKILL_MD")

	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	pol := WorkspaceWriteSandboxPolicy(canonRoot, false, nil)
	norm, err := NormalizeSandboxPolicy(pol)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatalf("NewOSSandboxRunner: %v", err)
	}
	defer func() {
		if closeErr := runner.Close(); closeErr != nil {
			t.Errorf("close runner: %v", closeErr)
		}
	}()

	for _, tc := range []struct {
		name   string
		path   string
		secret string
	}{
		{"models.json", modelsPath, "SECRET_MODEL_KEY"},
		{"sessions", sessionFile, "SECRET_SESSION_DATA"},
		{"journals", journalFile, "SECRET_JOURNAL_DATA"},
		{"daemon.db", daemonDB, "SECRET_DAEMON_DB"},
	} {
		res, err := runner.Run(ctx, canonRoot, fmt.Sprintf("cat %q", tc.path), 10*time.Second, nil)
		if err != nil {
			t.Fatalf("runner.Run(%s): %v", tc.name, err)
		}
		if res.ExitCode == 0 || strings.Contains(res.Output, tc.secret) {
			t.Fatalf("Seatbelt must block reading %s (%s): code=%d out=%q", tc.name, tc.path, res.ExitCode, res.Output)
		}
	}

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{"settings.json", settingsPath, "ok-settings"},
		{"AGENTS.md", agentsPath, "READABLE_AGENTS_MD"},
		{"SKILL.md", skillPath, "READABLE_SKILL_MD"},
	} {
		res, err := runner.Run(ctx, canonRoot, fmt.Sprintf("cat %q", tc.path), 10*time.Second, nil)
		if err != nil {
			t.Fatalf("runner.Run(%s): %v", tc.name, err)
		}
		if res.ExitCode != 0 || !strings.Contains(res.Output, tc.want) {
			t.Fatalf("Seatbelt should allow reading %s (%s): code=%d out=%q", tc.name, tc.path, res.ExitCode, res.Output)
		}
	}
}

func TestMacOSSeatbeltReadOnlyBash(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("TMPDIR", t.TempDir())
	root := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "/usr/bin/git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s: %v", args, out, err)
		}
	}
	runGit("init", "-q")
	runGit("-c", "user.name=Dura", "-c", "user.email=dura@example.invalid", "commit", "-qm", "baseline", "--allow-empty")
	if err := os.WriteFile(filepath.Join(root, "fixture.txt"), []byte("beta\nalpha\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hostTmp, err := os.MkdirTemp("/tmp", "dura-seatbelt-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(hostTmp); err != nil {
			t.Error(err)
		}
	})
	pol := ReadOnlySandboxPolicy(root, nil)
	// The private TMPDIR remains writable even under an explicit deny on its parent.
	pol.DenyWrite = []string{os.TempDir()}
	norm, err := NormalizeSandboxPolicy(pol)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := NewRestrictedHostBackendWithSandbox(root, true, runner, pol)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := backend.Close(); err != nil {
			t.Error(err)
		}
	}()
	bash, err := NewWithBackend(backend, []string{"bash"})
	if err != nil {
		t.Fatal(err)
	}
	var search string
	if rg, err := exec.LookPath("rg"); err == nil {
		search = fmt.Sprintf("%q -x beta fixture.txt", rg)
	}
	cmd := fmt.Sprintf(`set -e
%s
/usr/bin/git log -1 --format=%%s
sort fixture.txt > "$TMPDIR/sorted"
cat "$TMPDIR/sorted"
if touch workspace-leak || touch %q; then exit 91; fi
printf 'private=%%s\n' "$TMPDIR"
`, search, filepath.Join(hostTmp, "leak"))
	result, err := executeTool(t, bash[0], map[string]string{"command": cmd})
	if err != nil || !strings.Contains(result, "baseline\nalpha\nbeta\n") || (search != "" && !strings.HasPrefix(result, "beta\n")) {
		t.Fatalf("read-only bash output = %q, err = %v", result, err)
	}
	_, tmp, ok := strings.Cut(result, "private=")
	tmp = strings.TrimSpace(tmp)
	if !ok || !strings.HasPrefix(filepath.Base(tmp), "dura-ro-tmp-") {
		t.Fatalf("missing private temporary directory: %q", result)
	}
	for _, path := range []string{tmp, filepath.Join(root, "workspace-leak"), filepath.Join(hostTmp, "leak")} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unexpected residue at %q: %v", path, err)
		}
	}
}

func TestMacOSSeatbeltProtectRuntimeFilesScopedToRoot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	root := t.TempDir()
	secretDB := filepath.Join(root, "nested.sqlite")
	if err := os.WriteFile(secretDB, []byte("SECRET_SQLITE"), 0o600); err != nil {
		t.Fatal(err)
	}

	pol := WorkspaceWriteSandboxPolicy(root, false, nil)
	pol.ProtectRuntimeFiles = true
	norm, err := NormalizeSandboxPolicy(pol)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Runtime storage files inside policy.Root must be blocked.
	res, err := runner.Run(t.Context(), norm.Root, fmt.Sprintf("cat %q", filepath.Join(norm.Root, "nested.sqlite")), 10*time.Second, nil)
	if err != nil {
		t.Fatalf("runner.Run workspace sqlite: %v", err)
	}
	if res.ExitCode == 0 || strings.Contains(res.Output, "SECRET_SQLITE") {
		t.Fatalf("expected Seatbelt to block workspace sqlite, got code=%d out=%q", res.ExitCode, res.Output)
	}

	// Temporary test databases in TMPDIR (e.g. go test ./durable/...) must still work.
	res, err = runner.Run(t.Context(), norm.Root, `echo ok > "$TMPDIR/unit.db" && cat "$TMPDIR/unit.db"`, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("runner.Run tmpdb: %v", err)
	}
	if res.ExitCode != 0 || strings.TrimSpace(res.Output) != "ok" {
		t.Fatalf("expected TMPDIR unit.db to remain writable, got code=%d out=%q", res.ExitCode, res.Output)
	}
}
