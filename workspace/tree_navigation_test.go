package workspace_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
)

func TestNavigateTreeSummarizesAbandonedPath(t *testing.T) {
	for _, engine := range []string{"durable"} {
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
			path := filepath.Join(dir, "source.sqlite")
			fixture := filepath.Join(dir, "fixture.sqlite")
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
			writeSQLiteFixture(t, fixture, transcript.TranscriptMetadata{ID: "fixture", CWD: dir, Timestamp: stamp}, entries)
			if err := workspace.CloneTranscript(ctx, fixture, path, engine, cfg); err != nil {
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
			savedFixture := filepath.Join(dir, "saved-fixture.sqlite")
			writeSQLiteFixture(t, savedFixture, transcript.TranscriptMetadata{ID: "fixture", CWD: dir, Timestamp: stamp}, saved)
			_, decoded, err := workspace.ReadTranscript(ctx, savedFixture)
			if err != nil {
				t.Fatal(err)
			}
			last := decoded[len(decoded)-1]
			if last.ParentID != "common" || last.BranchSummary == nil || *last.BranchSummary != *tip.BranchSummary {
				t.Fatalf("round-trip tip = %+v", last)
			}
			clonedPath := filepath.Join(dir, "round-trip.sqlite")
			if err := workspace.CloneTranscript(ctx, savedFixture, clonedPath, engine, cfg); err != nil {
				t.Fatal(err)
			}
			cloned, err := workspace.Open(ctx, clonedPath, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer cloned.Close()
			if messages := cloned.Messages(); cloned.Head() != tip.ID || len(messages) != 3 ||
				!strings.Contains(messages[2].Content[0].Text, "path recap") {
				t.Fatalf("cloned head %q, context %v", cloned.Head(), messages)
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

func writeSQLiteFixture(t *testing.T, file string, metadata transcript.TranscriptMetadata, entries []transcript.Entry) {
	t.Helper()
	rt, err := durable.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(durablesession.SeedTranscriptWithMetadata(t.Context(), rt, entries, metadata), rt.Close()); err != nil {
		t.Fatal(err)
	}
}
