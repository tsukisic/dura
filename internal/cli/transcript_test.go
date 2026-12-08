package cli

import (
	"bufio"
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

func TestExportRejectsJSONLInput(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.jsonl")
	if err := os.WriteFile(path, []byte(`{"type":"dura-session","id":"legacy"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DURA_HOME", t.TempDir())
	ioFile, err := os.CreateTemp(t.TempDir(), "io-*")
	if err != nil {
		t.Fatal(err)
	}
	defer ioFile.Close()
	stderr := new(bytes.Buffer)
	dest := filepath.Join(dir, "out.html")
	err = Run(t.Context(), []string{"--export", path, dest}, ioFile, ioFile, stderr)
	if err == nil || !strings.Contains(err.Error(), "JSONL") {
		t.Fatalf("--export .jsonl input: err=%v, want JSONL rejection", err)
	}
	if _, statErr := os.Stat(dest); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("rejected export created destination: %v", statErr)
	}
}

type exportTestProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p exportTestProvider) Stream(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, request, emit)
}

func TestExportSavedSQLiteLeavesPendingPromptSuspended(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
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
	rawExport := runSavedExport(t, path, destination)
	header, exportedEntries := decodeExportedJSONL(t, rawExport)
	if header.ID == "" {
		t.Fatalf("exported JSONL missing header ID: %+v", header)
	}
	if len(exportedEntries) != 1 || exportedEntries[0].Message == nil || exportedEntries[0].Message.Content[0].Text != "pending request" {
		t.Fatalf("SQLite JSONL export entries: %+v", exportedEntries)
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
	t.Setenv("HOME", t.TempDir())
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

func decodeExportedJSONL(t *testing.T, raw []byte) (transcript.TranscriptMetadata, []transcript.Entry) {
	t.Helper()
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	var header transcript.TranscriptMetadata
	var entries []transcript.Entry
	first := true
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if first {
			first = false
			if meta, ok := transcript.DecodeTranscriptHeader(line); ok {
				header = meta
				continue
			}
		}
		var entry transcript.Entry
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("decode export entry %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan export: %v", err)
	}
	return header, entries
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
