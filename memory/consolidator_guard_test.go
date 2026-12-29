package memory

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSessionScanBaselineSkipsExistingOnlyReadsNew(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	piDir := filepath.Join(root, "pi")
	if err := os.MkdirAll(piDir, 0o755); err != nil {
		t.Fatal(err)
	}
	oldFile := filepath.Join(piDir, "old.jsonl")
	writeFixtureLine(t, oldFile, `{"type":"session","id":"old","timestamp":"2026-11-01T10:00:00Z","cwd":"/work/repo"}`+"\n"+
		`{"type":"message","timestamp":"2026-11-01T10:01:00Z","message":{"role":"user","content":"陈年旧对话"}}`+"\n")

	roots := &SessionSourceRoots{Pi: []string{piDir}}
	now := mustTime(t, "2026-11-27T12:00:00Z")
	first, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                now,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.SkippedBaseline != 1 || first.Scanned != 0 || first.Events != 0 {
		t.Fatalf("first baseline scan should skip existing: %+v", first)
	}

	// Add a brand new session after baseline; only the new one should be ingested.
	newFile := filepath.Join(piDir, "new.jsonl")
	writeFixtureLine(t, newFile, `{"type":"session","id":"new","timestamp":"2026-11-27T12:10:00Z","cwd":"/work/repo"}`+"\n"+
		`{"type":"message","timestamp":"2026-11-27T12:11:00Z","message":{"role":"user","content":"新的重要决策"}}`+"\n")

	second, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                mustTime(t, "2026-11-27T13:00:00Z"),
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Scanned != 1 || second.SkippedUnchanged != 1 || second.Events == 0 {
		t.Fatalf("second scan should only ingest new session: %+v", second)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != second.Events {
		t.Fatalf("events count=%d want %d", count, second.Events)
	}
}

func TestSessionScanFiltersTransientPaths(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	piDir := filepath.Join(root, "pi")
	if err := os.MkdirAll(piDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFixtureLine(t, filepath.Join(piDir, "tmp.jsonl"),
		`{"type":"session","id":"tmp1","timestamp":"2026-11-27T10:00:00Z","cwd":"/private/tmp/claude-501/scratchpad/agy-test"}`+"\n"+
			`{"type":"message","timestamp":"2026-11-27T10:01:00Z","message":{"role":"user","content":"测试一下音频"}}`+"\n")
	writeFixtureLine(t, filepath.Join(piDir, "real.jsonl"),
		`{"type":"session","id":"real1","timestamp":"2026-11-27T10:00:00Z","cwd":"/Users/dev/project-alpha"}`+"\n"+
			`{"type":"message","timestamp":"2026-11-27T10:01:00Z","message":{"role":"user","content":"正式项目架构决策"}}`+"\n")

	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:           &SessionSourceRoots{Pi: []string{piDir}},
		Now:             mustTime(t, "2026-11-27T12:00:00Z"),
		QuietPeriod:     0,
		FilterTransient: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.SkippedTransient != 1 || report.Scanned != 1 {
		t.Fatalf("expected 1 transient skipped and 1 scanned: %+v", report)
	}
	var scopes int
	if err := store.db.QueryRow(`SELECT COUNT(DISTINCT scope) FROM events`).Scan(&scopes); err != nil {
		t.Fatal(err)
	}
	if scopes != 1 {
		t.Fatalf("expected 1 non-transient scope, got %d", scopes)
	}
}

func TestResolveMemoryScopeOpenBotAgentDefaultsToGlobal(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	agentDir := filepath.Join(t.TempDir(), "OpenBot", "Agents", "agent-1234")
	if err := os.MkdirAll(agentDir, 0o755); err != nil {
		t.Fatal(err)
	}
	scope, err := engine.resolveMemoryScope(agentDir, "")
	if err != nil {
		t.Fatal(err)
	}
	if scope.Scope != memoryGlobalScope {
		t.Fatalf("OpenBot agent dir should default to global, got %+v", scope)
	}
	explicit, err := engine.resolveMemoryScope(agentDir, "project:github.com/acme/repo")
	if err != nil {
		t.Fatal(err)
	}
	if explicit.Scope != "project:github.com/acme/repo" {
		t.Fatalf("explicit scope must override OpenBot default, got %+v", explicit)
	}
}

func TestResolveClientCwdExpandsRelativeAndEmpty(t *testing.T) {
	dir := t.TempDir()
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		resolvedDir = dir
	}
	orig, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(orig) }()

	if got := resolveClientCwd("."); got != resolvedDir {
		t.Fatalf("resolveClientCwd(\".\")=%q want %q", got, resolvedDir)
	}
	if got := resolveClientCwd(""); got != resolvedDir {
		t.Fatalf("resolveClientCwd(\"\")=%q want %q", got, resolvedDir)
	}
}

func writeFixtureLine(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	_ = os.Chtimes(path, old, old)
}
