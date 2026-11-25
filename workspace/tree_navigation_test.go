package workspace_test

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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

func TestNavigateTreeSummarizesAbandonedPath(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			var request agent.Request
			var responseErr error
			var cancel context.CancelFunc
			cfg := sdk.Config{Model: "fixture", Provider: providerFunc(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				request = req
				if cancel != nil {
					cancel()
				}
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "path recap"}}}, responseErr
			})}
			dir := t.TempDir()
			path := filepath.Join(dir, "source")
			fixture := filepath.Join(dir, "fixture.jsonl")
			stamp := time.Now().UTC()
			message := func(id, parent, role, text string) transcript.Entry {
				return transcript.Entry{ID: id, ParentID: parent, Time: stamp, Type: transcript.EntryMessage,
					Message: &agent.Message{Role: role, Content: []agent.Block{{Type: "text", Text: text}}}}
			}
			entries := []transcript.Entry{
				message("root", "", "user", "shared goal"),
				message("common", "root", "assistant", "shared answer"),
				message("target", "common", "user", "destination draft"),
				message("left", "common", "user", "abandoned question"),
				message("right", "left", "assistant", "abandoned answer"),
				{ID: "compact", ParentID: "right", Time: stamp, Type: transcript.EntryCompaction,
					Compaction: &transcript.Compaction{Summary: "previous recap"}},
			}
			writeNativeJournal(t, fixture, transcript.TranscriptMetadata{ID: "fixture", CWD: dir, Timestamp: stamp}, entries)
			if err := workspace.ImportTranscript(ctx, fixture, path, engine, cfg); err != nil {
				t.Fatal(err)
			}
			w, err := workspace.Open(ctx, path, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			options := transcript.TreeOptions{Summarize: true, Instructions: "focus on decisions"}
			responseErr = errors.New("model failed")
			if _, err := w.NavigateTree(ctx, "target", options); !errors.Is(err, responseErr) || w.Head() != "compact" {
				t.Fatalf("failed summary changed the head to %q, error %v", w.Head(), err)
			}
			responseErr = nil
			callCtx, stop := context.WithCancel(ctx)
			defer stop()
			cancel = stop
			if _, err := w.NavigateTree(callCtx, "target", options); !errors.Is(err, context.Canceled) || w.Head() != "compact" {
				t.Fatalf("canceled summary changed the head to %q, error %v", w.Head(), err)
			}
			cancel = nil
			draft, err := w.NavigateTree(ctx, "target", options)
			if err != nil || draft != "destination draft" {
				t.Fatalf("navigate draft = %q, error %v", draft, err)
			}
			if len(request.Messages) != 1 || len(request.Tools) != 0 {
				t.Fatalf("unexpected summary request: %+v", request)
			}
			prompt := request.Messages[0].Content[0].Text
			for _, expected := range []string{"abandoned question", "abandoned answer", "previous recap", "focus on decisions"} {
				if !strings.Contains(prompt, expected) {
					t.Errorf("summary input lacks %q: %s", expected, prompt)
				}
			}
			for _, excluded := range []string{"shared goal", "shared answer", "destination draft"} {
				if strings.Contains(prompt, excluded) {
					t.Errorf("summary input contains %q: %s", excluded, prompt)
				}
			}
			saved := w.Entries()
			tip := saved[len(saved)-1]
			if len(saved) != len(entries)+1 || tip.ID != w.Head() || tip.ParentID != "common" ||
				tip.Type != transcript.EntryBranchSummary || tip.BranchSummary.FromID != "compact" {
				t.Fatalf("unexpected new tip: %+v", tip)
			}
			writeNativeJournal(t, fixture, transcript.TranscriptMetadata{ID: "fixture", CWD: dir, Timestamp: stamp}, saved)
			decoded, err := session.ReadEntries(ctx, fixture)
			if err != nil {
				t.Fatal(err)
			}
			last := decoded[len(decoded)-1]
			if last.ParentID != "common" || last.BranchSummary == nil || *last.BranchSummary != *tip.BranchSummary {
				t.Fatalf("round-trip tip = %+v", last)
			}
			importedPath := filepath.Join(dir, "round-trip")
			if err := workspace.ImportTranscript(ctx, fixture, importedPath, engine, cfg); err != nil {
				t.Fatal(err)
			}
			imported, err := workspace.Open(ctx, importedPath, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer imported.Close()
			if messages := imported.Messages(); imported.Head() != tip.ID || len(messages) != 3 ||
				!strings.Contains(messages[2].Content[0].Text, "path recap") {
				t.Fatalf("imported head %q, context %v", imported.Head(), messages)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := workspace.Open(ctx, path, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if messages := reopened.Messages(); reopened.Head() != tip.ID || len(messages) != 3 ||
				!strings.Contains(messages[2].Content[0].Text, "path recap") {
				t.Fatalf("reopened head %q, context %v", reopened.Head(), messages)
			}
			request = agent.Request{}
			if _, err := reopened.NavigateTree(ctx, "left", transcript.TreeOptions{}); err != nil || request.Model != "" {
				t.Fatalf("navigation without a summary sent a model request or failed: %v", err)
			}
		})
	}
}

func writeNativeJournal(t *testing.T, file string, metadata transcript.TranscriptMetadata, entries []transcript.Entry) {
	t.Helper()
	var journal bytes.Buffer
	encoder := json.NewEncoder(&journal)
	if err := transcript.EncodeTranscriptHeader(encoder, metadata); err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := encoder.Encode(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(file, journal.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
}
