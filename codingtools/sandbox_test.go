package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
)

type noopSandboxRunner struct {
	kind string
}

func (r noopSandboxRunner) Kind() string {
	if r.kind != "" {
		return r.kind
	}
	return "noop"
}

func (r noopSandboxRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (CommandResult, error) {
	return CommandResult{Output: "ok", ExitCode: 0}, nil
}

func (r noopSandboxRunner) Close() error { return nil }

func TestSandboxPolicyNormalizeHashAndEscape(t *testing.T) {
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}

	// Zero-value policy is strict (no network, no fallback).
	zeroNorm, err := NormalizeSandboxPolicy(SandboxPolicy{Root: root})
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy zero: %v", err)
	}
	if zeroNorm.AllowNetwork || zeroNorm.AllowFallback {
		t.Fatalf("zero-value policy must be strict: %+v", zeroNorm)
	}

	// DefaultSandboxPolicy sets StrictMissingDenyWrite: true, AllowNetwork: false, AllowFallback: false.
	def := DefaultSandboxPolicy(root)
	if !def.StrictMissingDenyWrite || def.AllowNetwork || def.AllowFallback {
		t.Fatalf("unexpected DefaultSandboxPolicy defaults: %+v", def)
	}

	// Non-existent nested target resolves via longest existing ancestor.
	norm, err := NormalizeSandboxPolicy(SandboxPolicy{
		Root:      root,
		DenyWrite: []string{filepath.Join(root, "does-not-exist", "child.env")},
	})
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy missing path: %v", err)
	}
	wantMissing := filepath.Join(canonRoot, "does-not-exist", "child.env")
	if !slices.Contains(norm.DenyWrite, wantMissing) {
		t.Fatalf("DenyWrite = %v, want %q", norm.DenyWrite, wantMissing)
	}

	// Out-of-root symlink inside Root is rejected.
	outside := t.TempDir()
	escapeLink := filepath.Join(root, "escape-link")
	if err := os.Symlink(outside, escapeLink); err != nil {
		t.Fatal(err)
	}
	if _, err := NormalizeSandboxPolicy(SandboxPolicy{
		Root:      root,
		DenyWrite: []string{escapeLink},
	}); err == nil {
		t.Fatal("expected out-of-root symlink in DenyWrite to be rejected")
	}

	// Symlink loop is rejected.
	loopA := filepath.Join(root, "loopA")
	loopB := filepath.Join(root, "loopB")
	if err := os.Symlink(loopB, loopA); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(loopA, loopB); err != nil {
		t.Fatal(err)
	}
	if _, err := NormalizeSandboxPolicy(SandboxPolicy{
		Root:      root,
		DenyWrite: []string{loopA},
	}); err == nil {
		t.Fatal("expected symlink loop to be rejected")
	}

	// PolicyHash covers the execution policy and is slice-order-independent.
	basePolicy := SandboxPolicy{
		Root:                   root,
		WritableRoots:          []string{root, os.TempDir()},
		DenyRead:               []string{filepath.Join(root, "secretA"), filepath.Join(root, "secretB")},
		DenyWrite:              []string{filepath.Join(root, ".env"), filepath.Join(root, ".dura")},
		ProtectedPaths:         []string{filepath.Join(root, "db.sqlite")},
		AllowNetwork:           false,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
	baseNorm, err := NormalizeSandboxPolicy(basePolicy)
	if err != nil {
		t.Fatal(err)
	}
	baseHash := baseNorm.PolicyHash()
	if len(baseHash) != 16 {
		t.Fatalf("PolicyHash len = %d, want 16", len(baseHash))
	}

	reordered := basePolicy
	reordered.DenyRead = []string{filepath.Join(root, "secretB"), filepath.Join(root, "secretA")}
	reordered.DenyWrite = []string{filepath.Join(root, ".dura"), filepath.Join(root, ".env")}
	reorderedNorm, err := NormalizeSandboxPolicy(reordered)
	if err != nil {
		t.Fatal(err)
	}
	if reorderedNorm.PolicyHash() != baseHash {
		t.Fatalf("PolicyHash should be order-independent: %q != %q", reorderedNorm.PolicyHash(), baseHash)
	}

	mutations := []struct {
		name   string
		mutate func(*SandboxPolicy)
	}{
		{"Root", func(p *SandboxPolicy) {
			other := t.TempDir()
			p.Root = other
			p.WritableRoots = []string{other}
			p.DenyRead = nil
			p.DenyWrite = nil
			p.ProtectedPaths = nil
		}},
		{"WritableRoots", func(p *SandboxPolicy) { p.WritableRoots = append(slices.Clone(p.WritableRoots), t.TempDir()) }},
		{"DenyRead", func(p *SandboxPolicy) { p.DenyRead = append(slices.Clone(p.DenyRead), filepath.Join(root, "secretC")) }},
		{"DenyWrite", func(p *SandboxPolicy) {
			p.DenyWrite = append(slices.Clone(p.DenyWrite), filepath.Join(root, ".git/hooks"))
		}},
		{"ProtectedPaths", func(p *SandboxPolicy) {
			p.ProtectedPaths = append(slices.Clone(p.ProtectedPaths), filepath.Join(root, "db.sqlite-wal"))
		}},
		{"AllowNetwork", func(p *SandboxPolicy) { p.AllowNetwork = true }},
		{"AllowFallback", func(p *SandboxPolicy) { p.AllowFallback = true }},
		{"StrictMissingDenyWrite", func(p *SandboxPolicy) { p.StrictMissingDenyWrite = false }},
	}
	for _, tc := range mutations {
		cp := basePolicy
		tc.mutate(&cp)
		n, err := NormalizeSandboxPolicy(cp)
		if err != nil {
			t.Fatalf("%s normalize: %v", tc.name, err)
		}
		if n.PolicyHash() == baseHash {
			t.Errorf("PolicyHash did not change when mutating %s", tc.name)
		}
	}

	// escapeSBPLString rejects control chars and escapes \ and ".
	for _, bad := range []string{"a\x00b", "a\nb", "a\rb"} {
		if _, err := escapeSBPLString(bad); err == nil {
			t.Errorf("escapeSBPLString(%q) should fail", bad)
		}
	}
	esc, err := escapeSBPLString(`dir "quote"\slash`)
	if err != nil {
		t.Fatalf("escapeSBPLString valid: %v", err)
	}
	if esc != `dir \"quote\"\\slash` {
		t.Fatalf("escapeSBPLString = %q, want %q", esc, `dir \"quote\"\\slash`)
	}
}

func TestSandboxToolsThreeTierPolicyAndOpenProbeZero(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}

	// Create normal files, existing DenyWrite files, readable (0644) DenyRead & ProtectedPaths files/dirs.
	mustWrite := func(rel, content string) {
		t.Helper()
		full := filepath.Join(canonRoot, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("src/main.go", "package main\n// NEEDLE_PUBLIC\n")
	mustWrite(".env", "API_ENV=NEEDLE_DENYWRITE_READABLE\n")
	mustWrite(".git/hooks/pre-commit", "#!/bin/sh\n# NEEDLE_HOOK\n")
	mustWrite("secrets/cred.txt", "TOP_SECRET=NEEDLE_DENYREAD\n")
	mustWrite("secrets/nested/key.pem", "PRIVATE=NEEDLE_DENYREAD_NESTED\n")
	mustWrite("session_store/session.sqlite", "SQLITE=NEEDLE_PROTECTED\n")
	mustWrite("session_store/journals/snap1", "JOURNAL=NEEDLE_PROTECTED_NESTED\n")

	policy := DefaultSandboxPolicy(canonRoot)
	policy.DenyRead = append(policy.DenyRead, filepath.Join(canonRoot, "secrets"))
	policy.ProtectedPaths = append(policy.ProtectedPaths, filepath.Join(canonRoot, "session_store"))

	backend, err := NewRestrictedHostBackendWithSandbox(canonRoot, false, noopSandboxRunner{kind: "test"}, policy)
	if err != nil {
		t.Fatalf("NewRestrictedHostBackendWithSandbox: %v", err)
	}
	defer backend.Close()

	if !strings.HasPrefix(backend.Version(), "2/sandbox-test/") {
		t.Fatalf("unexpected backend Version: %q", backend.Version())
	}

	var (
		probeMu     sync.Mutex
		probedPaths []string
	)
	backend.SetOpenProbe(func(p string) {
		probeMu.Lock()
		probedPaths = append(probedPaths, filepath.Clean(p))
		probeMu.Unlock()
	})

	names, err := ToolNames(ModeExecute)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(backend, names)
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]agent.Tool, len(tools))
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}

	// 1. Normal file write/edit/read succeeds.
	if _, err := byName["write"].Execute(ctx, json.RawMessage(`{"path":"src/new.txt","content":"hello world\n"}`), nil); err != nil {
		t.Fatalf("write normal file: %v", err)
	}
	if _, err := byName["edit"].Execute(ctx, json.RawMessage(`{"path":"src/new.txt","edits":[{"oldText":"world","newText":"sandbox"}]}`), nil); err != nil {
		t.Fatalf("edit normal file: %v", err)
	}
	readOut, err := byName["read"].Execute(ctx, json.RawMessage(`{"path":"src/new.txt"}`), nil)
	if err != nil || !strings.Contains(readOut[0].Text, "hello sandbox") {
		t.Fatalf("read normal file: out=%+v err=%v", readOut, err)
	}

	// 2. DenyWrite: write/edit rejected for both existing (.env, .git/hooks/pre-commit) and missing (.dura/cfg.json),
	//    while existing .env & .git/hooks/pre-commit remain readable!
	for _, target := range []string{".env", ".git/hooks/pre-commit", ".dura/cfg.json"} {
		args, _ := json.Marshal(map[string]string{"path": target, "content": "pwned"})
		if _, err := byName["write"].Execute(ctx, args, nil); !errors.Is(err, ErrSandboxPolicyDenied) {
			t.Fatalf("write %q should fail with ErrSandboxPolicyDenied, got %v", target, err)
		}
	}
	if _, err := byName["edit"].Execute(ctx, json.RawMessage(`{"path":".env","edits":[{"oldText":"API_ENV","newText":"HACKED"}]}`), nil); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("edit .env should fail with ErrSandboxPolicyDenied, got %v", err)
	}
	envRead, err := byName["read"].Execute(ctx, json.RawMessage(`{"path":".env"}`), nil)
	if err != nil || !strings.Contains(envRead[0].Text, "NEEDLE_DENYWRITE_READABLE") {
		t.Fatalf("existing DenyWrite .env must remain readable, out=%+v err=%v", envRead, err)
	}

	// 3. DenyRead: read denied.
	if _, err := byName["read"].Execute(ctx, json.RawMessage(`{"path":"secrets/cred.txt"}`), nil); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("read DenyRead file should fail with ErrSandboxPolicyDenied, got %v", err)
	}

	// 4. ProtectedPaths: BOTH read and write denied.
	if _, err := byName["read"].Execute(ctx, json.RawMessage(`{"path":"session_store/session.sqlite"}`), nil); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("read ProtectedPaths file should fail with ErrSandboxPolicyDenied, got %v", err)
	}
	if _, err := byName["write"].Execute(ctx, json.RawMessage(`{"path":"session_store/new.db","content":"x"}`), nil); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("write ProtectedPaths file should fail with ErrSandboxPolicyDenied, got %v", err)
	}

	// 5. ls filters DenyRead and ProtectedPaths entries, keeps normal + readable DenyWrite entries.
	lsOut, err := byName["ls"].Execute(ctx, json.RawMessage(`{"path":"."}`), nil)
	if err != nil {
		t.Fatalf("ls root: %v", err)
	}
	lsText := lsOut[0].Text
	if strings.Contains(lsText, "secrets") || strings.Contains(lsText, "session_store") {
		t.Fatalf("ls leaked denied/protected entries:\n%s", lsText)
	}
	if !strings.Contains(lsText, "src/") || !strings.Contains(lsText, ".env") {
		t.Fatalf("ls missing expected readable entries:\n%s", lsText)
	}

	// 6. Pure-Go grep & find from ".": must find public + readable DenyWrite, NEVER leak DenyRead/ProtectedPaths,
	//    and openProbe count on ALL DenyRead/ProtectedPaths paths & descendants must be STRICTLY 0!
	grepOut, err := byName["grep"].Execute(ctx, json.RawMessage(`{"pattern":"NEEDLE_","path":"."}`), nil)
	if err != nil {
		t.Fatalf("grep root: %v", err)
	}
	grepText := grepOut[0].Text
	if !strings.Contains(grepText, "NEEDLE_PUBLIC") || !strings.Contains(grepText, "NEEDLE_DENYWRITE_READABLE") {
		t.Fatalf("grep missing expected readable matches:\n%s", grepText)
	}
	if strings.Contains(grepText, "NEEDLE_DENYREAD") || strings.Contains(grepText, "NEEDLE_PROTECTED") {
		t.Fatalf("grep leaked denied/protected content:\n%s", grepText)
	}

	findOut, err := byName["find"].Execute(ctx, json.RawMessage(`{"pattern":"*","path":"."}`), nil)
	if err != nil {
		t.Fatalf("find root: %v", err)
	}
	findText := findOut[0].Text
	if strings.Contains(findText, "secrets") || strings.Contains(findText, "session_store") {
		t.Fatalf("find leaked denied/protected paths:\n%s", findText)
	}

	// Assert openProbe count on DenyRead & ProtectedPaths is strictly 0.
	secretsDir := filepath.Join(canonRoot, "secrets")
	sessionDir := filepath.Join(canonRoot, "session_store")
	probeMu.Lock()
	snapshot := slices.Clone(probedPaths)
	probeMu.Unlock()
	if len(snapshot) == 0 {
		t.Fatal("expected openProbe to observe normal directory/file opens")
	}
	for _, p := range snapshot {
		if pathMatchesOrWithin(secretsDir, p) || pathMatchesOrWithin(sessionDir, p) {
			t.Fatalf("openProbe observed forbidden open attempt on %q (must be strictly 0!)", p)
		}
	}
}

func TestBwrapArgsScenarioAAndB(t *testing.T) {
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}

	// Scenario A: Missing .env inside writable Root with StrictMissingDenyWrite: true
	// MUST fail closed with ErrSandboxPolicyUnenforceable and leave host unchanged.
	policyA := DefaultSandboxPolicy(canonRoot)
	normA, err := NormalizeSandboxPolicy(policyA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildBwrapArgs(normA, canonRoot, "echo hi"); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("Scenario A: expected ErrSandboxPolicyUnenforceable, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(canonRoot, ".env")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("Scenario A must not create missing .env on host, stat err=%v", statErr)
	}

	// Scenario B: Expressible existing targets -> verify 3-tier bwrap mounts + --unshare-net.
	if err := os.MkdirAll(filepath.Join(canonRoot, ".git", "hooks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(canonRoot, ".dura"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(canonRoot, ".env"), []byte("K=V\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	secretDir := filepath.Join(canonRoot, "secret_dir")
	secretFile := filepath.Join(canonRoot, "secret.key")
	protDir := filepath.Join(canonRoot, "journal_dir")
	protFile := filepath.Join(canonRoot, "session.sqlite")
	if err := os.MkdirAll(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(protDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(protFile, []byte("db"), 0o600); err != nil {
		t.Fatal(err)
	}

	policyB := SandboxPolicy{
		Root:                   canonRoot,
		WritableRoots:          []string{canonRoot, os.TempDir()},
		DenyWrite:              []string{filepath.Join(canonRoot, ".env"), filepath.Join(canonRoot, ".dura"), filepath.Join(canonRoot, ".git", "hooks")},
		DenyRead:               []string{secretDir, secretFile},
		ProtectedPaths:         []string{protDir, protFile},
		AllowNetwork:           false,
		StrictMissingDenyWrite: true,
	}
	normB, err := NormalizeSandboxPolicy(policyB)
	if err != nil {
		t.Fatal(err)
	}
	args, err := BuildBwrapArgs(normB, canonRoot, "echo ok")
	if err != nil {
		t.Fatalf("Scenario B BuildBwrapArgs: %v", err)
	}
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--unshare-net",
		"--ro-bind / /",
		"--tmpfs /tmp",
		"--bind " + canonRoot + " " + canonRoot,
		"--ro-bind " + filepath.Join(canonRoot, ".env") + " " + filepath.Join(canonRoot, ".env"),
		"--tmpfs " + secretDir + " --remount-ro " + secretDir,
		"--ro-bind /dev/null " + secretFile,
		"--tmpfs " + protDir + " --remount-ro " + protDir,
		"--ro-bind /dev/null " + protFile,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("bwrap args missing %q\nfull args: %s", want, joined)
		}
	}
}

func TestBwrapWorkspaceWriteEmptyRepoAndReadableRoots(t *testing.T) {
	ctx := context.Background()
	emptyRepo := t.TempDir()
	canonRepo, err := filepath.EvalSymlinks(emptyRepo)
	if err != nil {
		t.Fatal(err)
	}
	extraDir := t.TempDir()
	canonExtra, err := filepath.EvalSymlinks(extraDir)
	if err != nil {
		t.Fatal(err)
	}
	extraFile := filepath.Join(canonExtra, "ref.txt")
	if err := os.WriteFile(extraFile, []byte("EXTRA_READ_CONTENT\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	extraSecret := filepath.Join(canonExtra, "secret.env")
	if err := os.WriteFile(extraSecret, []byte("DENIED_IN_EXTRA\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Fresh empty repo (missing .env, .dura, .git/hooks) MUST launch cleanly under WorkspaceWriteSandboxPolicy
	//    without creating any placeholder files on host!
	policy := WorkspaceWriteSandboxPolicy(canonRepo, true, []string{canonExtra})
	policy.DenyRead = append(policy.DenyRead, extraSecret)
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	args, err := BuildBwrapArgs(norm, canonRepo, "echo ok")
	if err != nil {
		t.Fatalf("empty-repo WorkspaceWriteSandboxPolicy BuildBwrapArgs failed: %v", err)
	}
	joined := strings.Join(args, " ")
	if strings.Contains(joined, "--unshare-net") {
		t.Fatalf("AllowNetwork:true must not include --unshare-net: %s", joined)
	}
	if !strings.Contains(joined, "--ro-bind "+canonExtra+" "+canonExtra) {
		t.Fatalf("expected --ro-bind for ReadableRoots %q, got: %s", canonExtra, joined)
	}
	// Verify zero placeholder files were created on host!
	for _, rel := range []string{".env", ".dura", filepath.Join(".git", "hooks")} {
		if _, statErr := os.Lstat(filepath.Join(canonRepo, rel)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("placeholder %q should NOT exist on host, statErr=%v", rel, statErr)
		}
	}

	// 2. When .env DOES exist, OptionalDenyWrite ro-binds it.
	envFile := filepath.Join(canonRepo, ".env")
	if err := os.WriteFile(envFile, []byte("A=1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	args2, err := BuildBwrapArgs(norm, canonRepo, "echo ok")
	if err != nil {
		t.Fatalf("BuildBwrapArgs with .env: %v", err)
	}
	if !strings.Contains(strings.Join(args2, " "), "--ro-bind "+envFile+" "+envFile) {
		t.Fatalf("expected existing OptionalDenyWrite .env to be ro-bound: %v", args2)
	}

	// 3. Missing explicit DenyWrite or ProtectedPaths inside writable root STILL fails closed!
	strictExplicit := WorkspaceWriteSandboxPolicy(canonRepo, false, nil)
	strictExplicit.DenyWrite = []string{filepath.Join(canonRepo, "explicit-missing.lock")}
	normExplicit, err := NormalizeSandboxPolicy(strictExplicit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildBwrapArgs(normExplicit, canonRepo, "echo ok"); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("missing explicit DenyWrite must fail closed with ErrSandboxPolicyUnenforceable, got %v", err)
	}

	strictProt := WorkspaceWriteSandboxPolicy(canonRepo, false, nil)
	strictProt.ProtectedPaths = []string{filepath.Join(canonRepo, "missing.sqlite")}
	normProt, err := NormalizeSandboxPolicy(strictProt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildBwrapArgs(normProt, canonRepo, "echo ok"); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("missing ProtectedPaths must fail closed with ErrSandboxPolicyUnenforceable, got %v", err)
	}

	// 4. RestrictedHostBackend with ReadableRoots allows read/grep/find in extra dir,
	//    blocks write to extra dir, blocks OptionalDenyWrite in repo, and blocks DenyRead inside extra dir.
	sb, err := NewRestrictedHostBackendWithSandbox(canonRepo, false, noopSandboxRunner{kind: "fake"}, policy)
	if err != nil {
		t.Fatalf("NewRestrictedHostBackendWithSandbox: %v", err)
	}
	data, err := sb.ReadFile(ctx, extraFile)
	if err != nil || !strings.Contains(string(data), "EXTRA_READ_CONTENT") {
		t.Fatalf("ReadFile on ReadableRoot failed: data=%q err=%v", data, err)
	}
	if _, err := sb.ReadFile(ctx, extraSecret); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("ReadFile on DenyRead inside ReadableRoot must fail with ErrSandboxPolicyDenied, got %v", err)
	}
	if err := sb.WriteFile(ctx, extraFile, []byte("mutated")); err == nil {
		t.Fatalf("WriteFile to ReadableRoot must fail")
	}
	if err := sb.WriteFile(ctx, filepath.Join(".git", "hooks", "pre-commit"), []byte("evil")); !errors.Is(err, ErrSandboxPolicyDenied) {
		t.Fatalf("WriteFile to missing OptionalDenyWrite .git/hooks must still be denied by file tools, got %v", err)
	}

	tools, err := NewWithBackend(sb, []string{"read", "grep", "find"})
	if err != nil {
		t.Fatal(err)
	}
	rawGrep, _ := json.Marshal(map[string]any{"pattern": "EXTRA_READ_CONTENT", "path": canonExtra})
	grepOut, err := tools[1].Execute(ctx, rawGrep, nil)
	if err != nil || len(grepOut) == 0 || !strings.Contains(grepOut[0].Text, "EXTRA_READ_CONTENT") {
		t.Fatalf("sandbox grep on ReadableRoot failed: out=%+v err=%v", grepOut, err)
	}
	rawGrepDenied, _ := json.Marshal(map[string]any{"pattern": "DENIED_IN_EXTRA", "path": canonExtra})
	grepDeniedOut, err := tools[1].Execute(ctx, rawGrepDenied, nil)
	if err != nil || (len(grepDeniedOut) > 0 && strings.Contains(grepDeniedOut[0].Text, "DENIED_IN_EXTRA")) {
		t.Fatalf("sandbox grep leaked DenyRead inside ReadableRoot: out=%+v err=%v", grepDeniedOut, err)
	}
}

func TestDefaultDenyReadPathsAndOptionalDenyReadBwrap(t *testing.T) {
	home := t.TempDir()
	canonHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", canonHome)
	unsetEnvForTest(t, "DURA_HOME")
	unsetEnvForTest(t, "DURA_DATA_DIR")
	xdgConfig := filepath.Join(canonHome, ".xdg-config")
	t.Setenv("XDG_CONFIG_HOME", xdgConfig)
	memDir := filepath.Join(canonHome, ".agents", "memory")
	t.Setenv("DURA_MEMORY_DIR", memDir)

	userCfgDir, err := os.UserConfigDir()
	if err != nil {
		t.Fatalf("os.UserConfigDir: %v", err)
	}
	wantDefaultDataDir, err := canonicalizeWithAncestor(filepath.Join(userCfgDir, "dura"), 0)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Default env: covers original 5 + ~/.dura/{models.json,sessions,journals} + UserConfigDir/dura.
	pol := WorkspaceWriteSandboxPolicy(canonHome, false, nil)
	if len(pol.DenyRead) != 0 {
		t.Fatalf("default credentials should live in OptionalDenyRead, got DenyRead=%v", pol.DenyRead)
	}
	norm, err := NormalizeSandboxPolicy(pol)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy: %v", err)
	}
	for _, want := range []string{
		filepath.Join(canonHome, ".ssh"),
		filepath.Join(canonHome, ".aws"),
		filepath.Join(canonHome, ".gnupg"),
		filepath.Join(canonHome, ".config", "gh"),
		filepath.Join(canonHome, ".netrc"),
		filepath.Join(canonHome, ".dura", "models.json"),
		filepath.Join(canonHome, ".dura", "sessions"),
		filepath.Join(canonHome, ".dura", "journals"),
		wantDefaultDataDir,
	} {
		if !slices.Contains(norm.OptionalDenyRead, want) {
			t.Errorf("OptionalDenyRead missing %q; got %v", want, norm.OptionalDenyRead)
		}
		if err := norm.CheckRead(want); !errors.Is(err, ErrSandboxPolicyDenied) {
			t.Errorf("CheckRead(%q) = %v, want ErrSandboxPolicyDenied", want, err)
		}
	}
	// AGENTS.md, skills/, settings.json, and markdown memory dir remain readable.
	for _, allowed := range []string{
		filepath.Join(canonHome, ".dura", "AGENTS.md"),
		filepath.Join(canonHome, ".dura", "skills", "demo", "SKILL.md"),
		filepath.Join(canonHome, ".dura", "settings.json"),
		filepath.Join(memDir, "notes.md"),
	} {
		if err := norm.CheckRead(allowed); err != nil {
			t.Errorf("CheckRead(%q) should be allowed, got %v", allowed, err)
		}
	}

	// 2. Custom DURA_HOME & DURA_DATA_DIR override default paths.
	customDuraHome := filepath.Join(canonHome, "custom-dura")
	customDataDir := filepath.Join(canonHome, "custom-data")
	t.Setenv("DURA_HOME", customDuraHome)
	t.Setenv("DURA_DATA_DIR", customDataDir)

	customPol := WorkspaceWriteSandboxPolicy(canonHome, false, nil)
	customNorm, err := NormalizeSandboxPolicy(customPol)
	if err != nil {
		t.Fatalf("NormalizeSandboxPolicy custom env: %v", err)
	}
	for _, want := range []string{
		filepath.Join(customDuraHome, "models.json"),
		filepath.Join(customDuraHome, "sessions"),
		filepath.Join(customDuraHome, "journals"),
		customDataDir,
	} {
		if !slices.Contains(customNorm.OptionalDenyRead, want) {
			t.Errorf("custom OptionalDenyRead missing %q; got %v", want, customNorm.OptionalDenyRead)
		}
	}

	// 3. PolicyHash includes OptionalDenyRead and preserves legacy 9-field hash when empty.
	legacyBase := SandboxPolicy{
		Root:                   canonHome,
		WritableRoots:          []string{canonHome, os.TempDir()},
		DenyRead:               []string{filepath.Join(canonHome, "explicit-secret")},
		DenyWrite:              []string{filepath.Join(canonHome, ".env")},
		ProtectedPaths:         []string{filepath.Join(canonHome, "db.sqlite")},
		AllowNetwork:           false,
		AllowFallback:          false,
		StrictMissingDenyWrite: true,
	}
	legacyNorm, err := NormalizeSandboxPolicy(legacyBase)
	if err != nil {
		t.Fatal(err)
	}
	withOptRead := legacyBase
	withOptRead.OptionalDenyRead = []string{filepath.Join(customDuraHome, "models.json")}
	withOptReadNorm, err := NormalizeSandboxPolicy(withOptRead)
	if err != nil {
		t.Fatal(err)
	}
	if withOptReadNorm.PolicyHash() == legacyNorm.PolicyHash() {
		t.Fatalf("PolicyHash did not change when OptionalDenyRead was set")
	}

	// 4. Linux bwrap with Root == $HOME succeeds when most OptionalDenyRead entries are ENOENT,
	//    while hiding the ones that DO exist (file -> /dev/null, dir -> tmpfs remount-ro).
	if err := os.MkdirAll(filepath.Join(customDuraHome, "sessions"), 0o755); err != nil {
		t.Fatal(err)
	}
	modelsFile := filepath.Join(customDuraHome, "models.json")
	if err := os.WriteFile(modelsFile, []byte(`{"endpoints":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(customDataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	args, err := BuildBwrapArgs(customNorm, canonHome, "echo ok")
	if err != nil {
		t.Fatalf("BuildBwrapArgs(Root == HOME with missing OptionalDenyRead): %v", err)
	}
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--ro-bind /dev/null " + modelsFile,
		"--tmpfs " + filepath.Join(customDuraHome, "sessions") + " --remount-ro " + filepath.Join(customDuraHome, "sessions"),
		"--tmpfs " + customDataDir + " --remount-ro " + customDataDir,
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("bwrap args missing %q\nfull args: %s", want, joined)
		}
	}
	// Missing OptionalDenyRead (e.g. ~/.aws) must be skipped, not mounted.
	if strings.Contains(joined, filepath.Join(canonHome, ".aws")) {
		t.Errorf("missing OptionalDenyRead ~/.aws should be skipped in bwrap args: %s", joined)
	}
	// Explicit missing DenyRead under Root == $HOME still fails closed.
	strictPol := customPol
	strictPol.DenyRead = []string{filepath.Join(canonHome, "explicit-missing-secret")}
	strictNorm, err := NormalizeSandboxPolicy(strictPol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildBwrapArgs(strictNorm, canonHome, "echo ok"); !errors.Is(err, ErrSandboxPolicyUnenforceable) {
		t.Fatalf("missing explicit DenyRead must still fail closed with ErrSandboxPolicyUnenforceable, got %v", err)
	}
}
