package workspace_test

import (
	"context"
	"encoding/json"
	"errors"

	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

func TestSwitchDurableSessionsAndRejectInvalidOrJSONL(t *testing.T) {
	ctx := t.Context()
	cfg := sdk.Config{Provider: providerFunc(reply), Model: "test"}
	dir := t.TempDir()
	first := filepath.Join(dir, "first.sqlite")
	second := filepath.Join(dir, "second.sqlite")
	w, err := workspace.Open(ctx, first, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	seed, err := workspace.Open(ctx, second, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	if err := seed.Prompt(ctx, "seed second"); err != nil {
		t.Fatal(err)
	}
	if err := w.Prompt(ctx, "seed first"); err != nil {
		t.Fatal(err)
	}
	var events []agent.EventType
	detach := w.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventBranchChanged || event.Type == agent.EventAgentEnd {
			events = append(events, event.Type)
		}
	})
	defer detach()

	if err := w.Switch(ctx, second); err == nil || w.Path() != first || w.Engine() != "durable" || len(events) != 0 {
		t.Fatalf("locked switch: path=%s engine=%s events=%v err=%v", w.Path(), w.Engine(), events, err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		path, prompt string
	}{
		{second, "seed second"},
		{first, "seed first"},
	} {
		if err := w.Switch(ctx, tc.path); err != nil {
			t.Fatal(err)
		}
		msgs := w.Messages()
		if w.Path() != tc.path || w.Engine() != "durable" || len(msgs) != 2 || msgs[0].Content[0].Text != tc.prompt {
			t.Fatalf("switch: path=%s engine=%s messages=%v", w.Path(), w.Engine(), msgs)
		}
		if w.DurableTools() == nil {
			t.Fatal("durable controls unavailable")
		}
		if err := w.Prompt(ctx, "after switch"); err != nil {
			t.Fatal(err)
		}
		clone := filepath.Join(dir, filepath.Base(tc.path)+"-clone")
		if err := w.Clone(ctx, clone); err != nil {
			t.Fatal(err)
		}
		if engine, err := workspace.DetectEngine(clone); err != nil || engine != "durable" {
			t.Fatalf("clone engine=%s err=%v", engine, err)
		}
	}
	invalid := filepath.Join(dir, "invalid.jsonl")
	if err := os.WriteFile(invalid, []byte("invalid transcript\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.Switch(ctx, invalid); err == nil || w.Path() != first || w.Engine() != "durable" || len(w.Messages()) != 4 {
		t.Fatalf("invalid switch: path=%s engine=%s messages=%d err=%v", w.Path(), w.Engine(), len(w.Messages()), err)
	}
	archive := filepath.Join(dir, "archive.jsonl")
	if err := os.WriteFile(archive, []byte(`{"type":"dura-session","id":"arch"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.Switch(ctx, archive); err == nil || w.Path() != first {
		t.Fatalf("JSONL archive switch should fail, err=%v path=%s", err, w.Path())
	}
	newJSONL := filepath.Join(dir, "new.jsonl")
	if err := w.Switch(ctx, newJSONL); err == nil || w.Path() != first {
		t.Fatalf("non-existent .jsonl switch should fail, err=%v path=%s", err, w.Path())
	}
	if _, err := workspace.Open(ctx, newJSONL, "durable", cfg); err == nil {
		t.Fatal("workspace.Open accepted non-existent .jsonl path")
	}
	if _, err := workspace.DetectEngine(newJSONL); err == nil {
		t.Fatal("workspace.DetectEngine accepted .jsonl path")
	}
	if _, err := os.Stat(newJSONL); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected .jsonl path was created on disk: %v", err)
	}
	if err := w.Prompt(ctx, "after failed switch"); err != nil {
		t.Fatal(err)
	}
	want := []agent.EventType{
		agent.EventBranchChanged, agent.EventAgentEnd,
		agent.EventBranchChanged, agent.EventAgentEnd, agent.EventAgentEnd,
	}
	if !slices.Equal(events, want) {
		t.Fatalf("events=%v want=%v", events, want)
	}
}

func TestSwitchCreatesDurableForNewPath(t *testing.T) {
	ctx := t.Context()
	cfg := sdk.Config{Provider: providerFunc(reply), Model: "test"}
	w, err := workspace.Open(ctx, "", "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, name := range []string{"new.SQLITE", "untyped"} {
		path := filepath.Join(t.TempDir(), name)
		if err := w.Switch(ctx, path); err != nil {
			t.Fatal(err)
		}
		if err := w.Prompt(ctx, "confirm actual transcript format"); err != nil {
			t.Fatal(err)
		}
		engine, err := workspace.DetectEngine(path)
		if err != nil || engine != "durable" || w.Engine() != "durable" {
			t.Fatalf("path=%q workspace=%q detected=%q want=durable err=%v", path, w.Engine(), engine, err)
		}
	}
}

// Opening the next session validates its tool catalog after publishing setup.
type setupProbe struct {
	onSpec func()
}

func (p *setupProbe) Spec() agent.ToolSpec {
	if p.onSpec != nil {
		p.onSpec()
	}
	return agent.ToolSpec{Name: "setup_probe"}
}

func (*setupProbe) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}

func TestCancelledWorkspaceSetupRollsBackPublishedFiles(t *testing.T) {
	for _, engine := range []string{"durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			cfg := sdk.Config{Provider: providerFunc(reply), Model: "test"}
			probe := &setupProbe{}
			cfg.Tools = []agent.Tool{probe}
			w, err := workspace.Open(ctx, "", engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if err := w.Prompt(ctx, "original"); err != nil {
				t.Fatal(err)
			}
			head := w.Head()
			for _, operation := range []struct {
				name  string
				model string
				run   func(context.Context, string) error
			}{
				{"fork", "test", func(ctx context.Context, path string) error { return w.ForkSession(ctx, path, head, "at") }},
				{"new", "new-model", func(ctx context.Context, path string) error {
					return w.NewSessionWithModel(ctx, path, "original", "new-model")
				}},
			} {
				model := w.Model()
				path := filepath.Join(t.TempDir(), operation.name)
				operationCtx, cancel := context.WithCancel(ctx)
				probe.onSpec = func() {
					if _, err := os.Stat(path); err == nil {
						cancel()
					}
				}
				err := operation.run(operationCtx, path)
				cancel()
				probe.onSpec = nil
				if !errors.Is(err, context.Canceled) || w.Path() != "" || w.Head() != head || w.Model() != model {
					t.Fatalf("%s error=%v active path=%q head=%q model=%q", operation.name, err, w.Path(), w.Head(), w.Model())
				}
				for _, artifact := range []string{path, path + ".parent"} {
					if _, err := os.Stat(artifact); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("left failed setup artifact %s: %v", artifact, err)
					}
				}
				if err := operation.run(ctx, path); err != nil {
					t.Fatalf("retry %s: %v", operation.name, err)
				}
				if got := w.Model(); got != operation.model {
					t.Fatalf("retry %s selected %q, want %q", operation.name, got, operation.model)
				}
				if err := w.Switch(ctx, ""); err != nil {
					t.Fatal(err)
				}
				if err := w.Prompt(ctx, "original"); err != nil {
					t.Fatal(err)
				}
				head = w.Head()
			}
		})
	}
}
