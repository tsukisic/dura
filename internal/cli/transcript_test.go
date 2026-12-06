package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
)

func TestExportSavedNativeJSONL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "native.jsonl")
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	entries := []transcript.Entry{
		{ID: "root", Type: transcript.EntryMessage, Time: stamp, Message: &agent.Message{
			Role: "user", Content: []agent.Block{{Type: "text", Text: "<native>"}},
		}},
		{ID: "compact", ParentID: "root", Type: transcript.EntryCompaction, Time: stamp, Compaction: &transcript.Compaction{
			Summary: "earlier conversation",
		}},
	}
	var journal bytes.Buffer
	for _, entry := range entries {
		if err := json.NewEncoder(&journal).Encode(entry); err != nil {
			t.Fatal(err)
		}
	}
	journal.WriteString(`{"type":"message","id":"interrupted"`)
	if err := os.WriteFile(path, journal.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	html := runSavedExport(t, path, filepath.Join(filepath.Dir(path), "native.html"))
	if !bytes.Contains(html, []byte("&lt;native&gt;")) {
		t.Fatalf("HTML omitted the original pre-compaction message: %s", html)
	}
	destination := filepath.Join(filepath.Dir(path), "native-export.jsonl")
	runSavedExport(t, path, destination)
	archive, err := readSavedArchive(t.Context(), destination)
	if err != nil {
		t.Fatal(err)
	}
	if archive.ID != "native" || !archive.Timestamp.Equal(stamp) || len(archive.Entries) != 2 ||
		archive.Entries[1].ParentID != "root" || archive.Entries[1].Compaction.Summary != "earlier conversation" {
		t.Fatalf("native archive: %+v", archive)
	}
	unchanged, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(unchanged, journal.Bytes()) {
		t.Fatalf("native source changed during export: %v", err)
	}
}

type exportTestProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p exportTestProvider) Stream(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, request, emit)
}

func TestExportSavedSQLiteLeavesPendingPromptSuspended(t *testing.T) {
	path := filepath.Join(t.TempDir(), "durable.data")
	ctx := context.Background()
	promptCtx, suspend := context.WithCancel(ctx)
	defer suspend()
	calls := 0
	cfg := sdk.Config{Model: "fixture", Provider: exportTestProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		calls++
		suspend()
		return agent.Reply{}, context.Canceled
	})}
	s, err := durablesession.Open(ctx, path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Prompt(promptCtx, "pending request"); !errors.Is(err, context.Canceled) {
		t.Fatalf("suspending prompt: %v", err)
	}
	if !s.HasPending() || calls != 1 {
		t.Fatalf("fixture pending = %t, provider calls = %d", s.HasPending(), calls)
	}
	html := runSavedExport(t, path, filepath.Join(filepath.Dir(path), "durable.html"))
	if !bytes.Contains(html, []byte("pending request")) {
		t.Fatalf("HTML omitted the saved prompt: %s", html)
	}
	destination := filepath.Join(filepath.Dir(path), "durable-export.jsonl")
	runSavedExport(t, path, destination)
	archive, err := readSavedArchive(t.Context(), destination)
	if err != nil {
		t.Fatal(err)
	}
	if len(archive.Entries) != 1 || archive.Entries[0].Message.Content[0].Text != "pending request" {
		t.Fatalf("SQLite entries: %+v", archive.Entries)
	}
	forkDir := t.TempDir()
	_, closeFrontend := startTestFrontend(t, t.Context(), "--fork", path, "--session-dir", forkDir,
		"--session-id", "fork", "--model", "fixture", "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--no-tools")
	closeFrontend()
	files, err := os.ReadDir(forkDir)
	if err != nil || len(files) != 1 {
		t.Fatalf("fork directory: %v, %v", files, err)
	}
	_, entries, err := workspace.ReadTranscript(ctx, filepath.Join(forkDir, files[0].Name()))
	if err != nil || len(entries) != 1 || entries[0].Message.Content[0].Text != "pending request" {
		t.Fatalf("forked durable transcript: %+v, %v", entries, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := durablesession.Open(ctx, path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reopened.HasPending() || len(reopened.Entries()) != 1 {
		t.Fatalf("export changed pending generation: pending = %t, entries = %+v", reopened.HasPending(), reopened.Entries())
	}
}

func runSavedExport(t *testing.T, path, destination string) []byte {
	t.Helper()
	t.Setenv("DURA_HOME", t.TempDir())
	stdout, err := os.CreateTemp(t.TempDir(), "stdout-*")
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stderr := new(bytes.Buffer)
	if err := Run(ctx, []string{"--export", path, destination}, stdout, stdout, stderr); err != nil {
		t.Fatalf("--export: %v, stderr: %s", err, stderr)
	}
	report, err := os.ReadFile(stdout.Name())
	if err != nil || string(report) != destination+"\n" {
		t.Fatalf("--export stdout = %q, %v", report, err)
	}
	data, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// An SDK history can select an older leaf or the root without appending an entry.
type selectedExportHistory struct {
	*durablesession.Session
	head string
}

func (s selectedExportHistory) Head() string { return s.head }

func TestLiveHTMLUsesSelectedHead(t *testing.T) {
	s, err := durablesession.OpenMemory(t.Context(), sdk.Config{Model: "fixture", Provider: exportTestProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "assistant answer"}}}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Prompt(t.Context(), "earlier selection"); err != nil {
		t.Fatal(err)
	}
	head := s.Head()
	if err := s.Prompt(t.Context(), "newer selection"); err != nil {
		t.Fatal(err)
	}
	for _, selected := range []string{head, ""} {
		var out bytes.Buffer
		if err := exportTranscript(&out, "session.html", selectedExportHistory{Session: s, head: selected}); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out.String(), "newer selection") || strings.Contains(out.String(), "earlier selection") != (selected != "") {
			t.Fatalf("HTML for head %q: %s", selected, out.String())
		}
	}
}
