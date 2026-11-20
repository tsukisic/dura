package codemode_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

type historyModel struct{}

func (historyModel) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	last := req.Messages[len(req.Messages)-1]
	if last.Role == "tool" {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
	}
	args, err := json.Marshal(map[string]string{"code": last.Content[0].Text})
	if err != nil {
		return agent.Reply{}, err
	}
	return agent.Reply{Content: []agent.Block{{Type: "tool_call", ID: "store-call", Name: "codemode", Arguments: args}}, StopReason: "tool_calls"}, nil
}

func TestCodemodeStoreFollowsWorkspaceAncestry(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "history")
			cfg := session.Config{Provider: historyModel{}, Model: "fixture"}
			w, err := workspace.Open(ctx, path, engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			branch := func() ([]session.Entry, error) {
				return session.Branch(w.Entries(), w.Head())
			}
			store := codemode.NewTranscriptStore(branch, nil)
			tool, err := codemode.NewWithStore(nil, store)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.SetTools([]agent.Tool{tool}); err != nil {
				t.Fatal(err)
			}
			check := func(want string) {
				t.Helper()
				values, err := store.Load(ctx)
				if got := string(values["key"]); err != nil || got != want {
					t.Fatalf("key=%s want=%s err=%v", got, want, err)
				}
			}
			if err := w.Prompt(ctx, `store("key", "before")`); err != nil {
				t.Fatal(err)
			}
			before := w.Head()
			if err := w.Prompt(ctx, `store("key", undefined)`); err != nil {
				t.Fatal(err)
			}
			after := w.Head()
			check("")
			if err := w.Fork(ctx, before); err != nil {
				t.Fatal(err)
			}
			check(`"before"`)
			if err := w.Prompt(ctx, `store("key", null)`); err != nil {
				t.Fatal(err)
			}
			check("null")
			if err := w.Fork(ctx, after); err != nil {
				t.Fatal(err)
			}
			check("")
		})
	}
}
