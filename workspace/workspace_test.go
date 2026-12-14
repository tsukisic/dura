package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

type providerFunc func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p providerFunc) Stream(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, request, emit)
}

func reply(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	text := "answer"
	if len(request.Tools) == 1 {
		text = request.Model + "/" + request.System + "/" + request.Tools[0].Name
	}
	block := agent.Block{Type: "text", Text: text}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "stop"}, emit(block)
}

type tool struct{ name string }

func (t tool) Spec() agent.ToolSpec { return agent.ToolSpec{Name: t.name} }

func (t tool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, errors.New("unexpected tool call")
}

func TestSwitchPreservesConfigurationAndSubscription(t *testing.T) {
	for _, engine := range []string{"durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "first")
			next := filepath.Join(t.TempDir(), "second")
			started, gate := make(chan struct{}), make(chan struct{})
			cfg := sdk.Config{Model: "first", Provider: providerFunc(func(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
				if request.Model == "first" {
					close(started)
					select {
					case <-gate:
					case <-ctx.Done():
						return agent.Reply{}, ctx.Err()
					}
				}
				return reply(ctx, request, emit)
			})}
			w, err := workspace.Open(ctx, path, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			var events []agent.EventType
			var deltas []string
			unsubscribe := w.Subscribe(func(event agent.Event) {
				events = append(events, event.Type)
				if event.Type == agent.EventMessageDelta {
					deltas = append(deltas, event.Block.Text)
				}
			})
			done := make(chan error, 1)
			go func() { done <- w.Prompt(ctx, "before switch") }()
			<-started
			if err := w.Switch(ctx, next); !errors.Is(err, sdk.ErrBusy) {
				t.Fatalf("busy Switch error = %v", err)
			}
			close(gate)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := w.SetModel("second"); err != nil {
				t.Fatal(err)
			}
			w.SetSystemPrompt("updated")
			if _, err := w.SetTools([]agent.Tool{tool{"registered"}}); err != nil {
				t.Fatal(err)
			}
			if err := w.Switch(ctx, filepath.Join(next, "missing-parent")); err == nil || w.Path() != path {
				t.Fatalf("failed Switch error = %v, path = %s", err, w.Path())
			}
			if err := w.Switch(ctx, next); err != nil {
				t.Fatal(err)
			}
			if w.Model() != "second" || w.Path() != next || len(w.Messages()) != 0 {
				t.Fatalf("switched: model=%s path=%s messages=%+v", w.Model(), w.Path(), w.Messages())
			}
			if err := w.Prompt(ctx, "after switch"); err != nil {
				t.Fatal(err)
			}

			var lifecycle []agent.EventType
			for _, event := range events {
				switch event {
				case agent.EventAgentStart, agent.EventAgentEnd, agent.EventBranchChanged:
					lifecycle = append(lifecycle, event)
				}
			}
			want := []agent.EventType{agent.EventAgentStart, agent.EventAgentEnd, agent.EventBranchChanged, agent.EventAgentStart, agent.EventAgentEnd}
			if !slices.Equal(lifecycle, want) || !slices.Equal(deltas, []string{"answer", "second/updated/registered"}) {
				t.Fatalf("events = %v, deltas = %v", lifecycle, deltas)
			}
			unsubscribe()
			n := len(events)
			if err := w.Switch(ctx, path); err != nil {
				t.Fatal(err)
			}
			if len(events) != n || len(w.Messages()) != 2 {
				t.Fatalf("detached switch delivered %d new events, restored %d messages", len(events)-n, len(w.Messages()))
			}
		})
	}
}

func TestCloneAndImportPreserveTranscriptTree(t *testing.T) {
	ctx := t.Context()
	cfg := sdk.Config{Provider: providerFunc(reply), Model: "test"}
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "source.sqlite")
	source, err := workspace.Open(ctx, srcPath, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if err := source.Prompt(ctx, "original branch"); err != nil {
		t.Fatal(err)
	}
	oldHead := source.Head()
	if err := source.Fork(ctx, source.Entries()[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := source.Prompt(ctx, "new branch"); err != nil {
		t.Fatal(err)
	}
	if err := source.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}
	entries, messages, head := source.Entries(), source.Messages(), source.Head()
	for _, engine := range []string{"durable"} {
		t.Run(engine, func(t *testing.T) {
			initial := filepath.Join(dir, engine+"-initial")
			w, err := workspace.Open(ctx, initial, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			clonedFromSrc := filepath.Join(dir, engine+"-cloned-from-src")
			if err := workspace.CloneTranscript(ctx, srcPath, clonedFromSrc, engine, cfg); err != nil {
				t.Fatal(err)
			}
			if w.Path() != initial {
				t.Fatalf("CloneTranscript selected another session: %s", w.Path())
			}
			if err := workspace.CloneTranscript(ctx, srcPath, clonedFromSrc, engine, cfg); !errors.Is(err, os.ErrExist) {
				t.Fatalf("clone over existing file: %v", err)
			}
			if err := w.Switch(ctx, clonedFromSrc); err != nil {
				t.Fatal(err)
			}
			cloned := filepath.Join(dir, engine+"-cloned")
			if err := w.Clone(ctx, cloned); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{cloned, clonedFromSrc} {
				if err := w.Switch(ctx, path); err != nil {
					t.Fatal(err)
				}
				if w.Head() != head || !reflect.DeepEqual(w.Entries(), entries) || !reflect.DeepEqual(w.Messages(), messages) {
					t.Fatalf("unexpected restored transcript in %s", path)
				}
			}
			if err := w.Fork(ctx, oldHead); err != nil {
				t.Fatal(err)
			}
			if got := w.Messages(); len(got) != 2 || got[0].Content[0].Text != "original branch" {
				t.Fatalf("fork on imported tree=%+v", got)
			}
			if err := w.Prompt(ctx, "after fork"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDurableMemoryWorkspaceTransitions(t *testing.T) {
	ctx := t.Context()
	cfg := sdk.Config{Model: "test", Provider: providerFunc(reply)}
	w, err := workspace.Open(ctx, "", "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.Prompt(ctx, "memory"); err != nil {
		t.Fatal(err)
	}
	if len(w.Messages()) != 2 || w.Path() != "" || w.Engine() != "durable" {
		t.Fatalf("initial memory workspace: path=%q engine=%s messages=%v", w.Path(), w.Engine(), w.Messages())
	}
	if err := w.NewSession(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	if w.Path() != "" || len(w.Messages()) != 0 {
		t.Fatalf("new memory workspace: path=%q messages=%v", w.Path(), w.Messages())
	}
	path := filepath.Join(t.TempDir(), "saved.sqlite")
	if err := w.NewSession(ctx, path, ""); err != nil {
		t.Fatal(err)
	}
	if err := w.Prompt(ctx, "saved"); err != nil {
		t.Fatal(err)
	}
	if err := w.Switch(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if w.Path() != "" || w.Engine() != "durable" || len(w.Messages()) != 0 {
		t.Fatalf("switched to memory: path=%q engine=%s messages=%v", w.Path(), w.Engine(), w.Messages())
	}
	if err := w.Switch(ctx, path); err != nil {
		t.Fatal(err)
	}
	if messages := w.Messages(); w.Path() != path || len(messages) != 2 || messages[0].Content[0].Text != "saved" {
		t.Fatalf("switched to saved session: path=%q messages=%v", w.Path(), messages)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Prompt(ctx, "closed"); !errors.Is(err, workspace.ErrClosed) {
		t.Fatalf("prompt after close = %v", err)
	}
}

func TestSwitchConfiguredClearsModelWhenProviderReplaced(t *testing.T) {
	ctx := t.Context()
	dirA := t.TempDir()
	dirB := t.TempDir()
	pathA := filepath.Join(dirA, "a.sqlite")
	pathA2 := filepath.Join(dirA, "a2.sqlite")
	pathB := filepath.Join(dirB, "b.sqlite")

	provA := providerFunc(reply)
	provB := providerFunc(reply)

	// Prepare empty target sessions in A and B so DetectEngine succeeds.
	for _, item := range []struct {
		path string
		cwd  string
	}{
		{pathA2, dirA},
		{pathB, dirB},
	} {
		s, err := workspace.Open(ctx, item.path, "durable", sdk.Config{CWD: item.cwd, Provider: provB})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}

	w, err := workspace.Open(ctx, pathA, "durable", sdk.Config{CWD: dirA, Model: "projectA/model", Provider: provA})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Errorf("close workspace: %v", err)
		}
	}()

	// Same-project switch (provider == nil, model == "") must preserve current model.
	if err := w.SwitchConfigured(ctx, pathA2, dirA, func(_ context.Context, apply workspace.SwitchExecution) error {
		_, err := apply("", nil, "", nil)
		return err
	}); err != nil {
		t.Fatalf("same-project switch: %v", err)
	}
	if got := w.Model(); got != "projectA/model" {
		t.Fatalf("same-project switch model = %q, want projectA/model", got)
	}

	// Cross-project switch (provider != nil, model == "") must clear the previous project's model.
	if err := w.SwitchConfigured(ctx, pathB, dirB, func(_ context.Context, apply workspace.SwitchExecution) error {
		_, err := apply("", provB, "project B system", nil)
		return err
	}); err != nil {
		t.Fatalf("cross-project switch with empty model: %v", err)
	}
	if got := w.Model(); got != "" {
		t.Fatalf("cross-project switch model = %q, want empty", got)
	}
}
