package memory

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriterLockContentionPreventsOfflineSplitBrain(t *testing.T) {
	shortRoot, err := os.MkdirTemp("/tmp", "dura-wlock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shortRoot) })

	memRoot := filepath.Join(t.TempDir(), "memory")
	t.Setenv(dataDirEnv, shortRoot)
	t.Setenv(duraMemoryEnv, memRoot)

	// 1. Live daemon acquires memory-writer.lock BEFORE opening engine (durad.sock not bound yet).
	daemonLock, err := AcquireWriterLock(shortRoot)
	if err != nil {
		t.Fatalf("AcquireWriterLock: %v", err)
	}
	// Second non-blocking acquisition immediately fails with ErrWriterLocked.
	if _, err := AcquireWriterLock(shortRoot); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("expected ErrWriterLocked on concurrent lock attempt, got %v", err)
	}

	// 2. While daemonLock is held and durad.sock is unreachable, openMemoryAccess MUST NOT
	// concurrently direct-open memory.db — it must fail cleanly with ErrWriterLocked.
	if _, err := openMemoryAccess(); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("expected openMemoryAccess to refuse offline open while writer lock held, got %v", err)
	}

	// 3. When durad binds durad.sock while STILL holding memory-writer.lock,
	// openMemoryAccess forwards over durad.sock cleanly!
	eng, err := Open(Config{DataDir: shortRoot, MemoryDir: memRoot})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	sockPath := DefaultSocketPath(shortRoot)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen %s: %v", sockPath, err)
	}
	mux := http.NewServeMux()
	eng.RegisterHTTPHandlers(mux)
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { _ = srv.Close() })

	access, err := openMemoryAccess()
	if err != nil {
		t.Fatalf("openMemoryAccess with live durad.sock: %v", err)
	}
	if access.socket != sockPath || access.engine != nil {
		access.close()
		t.Fatalf("expected socket-backed access, got %+v", access)
	}
	access.close()

	// 4. Stop socket and release daemonLock -> offline openMemoryAccess acquires the writer lock,
	// serves locally, and releases the lock on close().
	_ = srv.Close()
	_ = os.Remove(sockPath)
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	if err := daemonLock.Release(); err != nil {
		t.Fatal(err)
	}

	offlineAccess, err := openMemoryAccess()
	if err != nil {
		t.Fatalf("offline openMemoryAccess after daemon release: %v", err)
	}
	if offlineAccess.engine == nil || offlineAccess.lock == nil {
		offlineAccess.close()
		t.Fatalf("expected locked offline engine, got %+v", offlineAccess)
	}
	// While offlineAccess is open, no other writer can grab memory-writer.lock.
	if _, err := AcquireWriterLock(shortRoot); !errors.Is(err, ErrWriterLocked) {
		offlineAccess.close()
		t.Fatalf("expected ErrWriterLocked while offlineAccess is open, got %v", err)
	}
	offlineAccess.close()

	// After close(), writer lock is cleanly released.
	reacquired, err := AcquireWriterLock(shortRoot)
	if err != nil {
		t.Fatalf("expected lock to be released after offlineAccess.close(): %v", err)
	}
	_ = reacquired.Release()
}

func TestFileActivitySummaryReader(t *testing.T) {
	ctx := context.Background()

	// Empty or missing directory returns empty slice with nil error.
	if list, err := (FileActivitySummaryReader{Dir: ""}).ReadSummaries(ctx); err != nil || len(list) != 0 {
		t.Fatalf("empty dir: list=%v err=%v", list, err)
	}
	if list, err := (FileActivitySummaryReader{Dir: filepath.Join(t.TempDir(), "missing")}).ReadSummaries(ctx); err != nil || len(list) != 0 {
		t.Fatalf("missing dir: list=%v err=%v", list, err)
	}

	dir := t.TempDir()
	from := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	to := from.Add(30 * time.Minute)

	// Same window in both JSON and Markdown -> Markdown MUST win.
	mdSummary := Summary{
		Level: intervalLevel,
		From:  from,
		To:    to,
		Title: "Markdown Title Wins",
		Text:  "MD_BODY_PREFERRED",
		Sources: []Item{
			{ID: "com.mitchellh.ghostty", Name: "Ghostty"},
		},
	}
	if err := os.WriteFile(filepath.Join(dir, "a_window.json"), []byte(`{
		"level":"interval",
		"from":"2026-12-01T10:00:00Z",
		"to":"2026-12-01T10:30:00Z",
		"title":"JSON Title Loses",
		"text":"JSON_BODY_SHADOWED",
		"sources":[{"id":"com.mitchellh.ghostty","name":"Ghostty"}]
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b_window.md"), formatSummaryMarkdown(mdSummary), 0o600); err != nil {
		t.Fatal(err)
	}

	// System activity source must be filtered out.
	sysSummary := Summary{
		Level: intervalLevel,
		From:  to,
		To:    to.Add(30 * time.Minute),
		Title: "ScreenSaver",
		Text:  "SHOULD_BE_FILTERED",
		Sources: []Item{
			{ID: "com.apple.ScreenSaver.Engine", Name: "ScreenSaver"},
		},
	}
	if err := os.WriteFile(filepath.Join(dir, "c_system.md"), formatSummaryMarkdown(sysSummary), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := (FileActivitySummaryReader{Dir: dir}).ReadSummaries(ctx)
	if err != nil {
		t.Fatalf("ReadSummaries: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 filtered summary (MD over JSON), got %d: %+v", len(got), got)
	}
	if got[0].Text != "MD_BODY_PREFERRED" || got[0].Title != "Markdown Title Wins" {
		t.Fatalf("expected Markdown summary to win, got %+v", got[0])
	}
}

func TestOfflineMemoryCloseLogsUnlockFailure(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	lock, err := AcquireWriterLock(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Closing the descriptor underneath the lock forces LOCK_UN to fail.
	if err := lock.file.Close(); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	access := &memoryAccess{lock: lock}
	access.close()
	if logs := output.String(); !strings.Contains(logs, "level=WARN") ||
		!strings.Contains(logs, lock.Path()) || !strings.Contains(logs, "bad file descriptor") {
		t.Fatalf("missing structured unlock failure: %q", logs)
	}
}
