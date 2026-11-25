package workspace_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

func TestHistoricalModelSelection(t *testing.T) {
	for engine, suffix := range map[string]string{"session": ".jsonl", "durable": ".sqlite"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			path := filepath.Join(dir, "original"+suffix)
			var requested string
			cfg := sdk.Config{Model: "fixture/alpha:high", Provider: providerFunc(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
				requested = req.Model
				return reply(ctx, req, emit)
			})}
			open := func(path string) *workspace.Workspace {
				t.Helper()
				w, err := workspace.Open(ctx, path, engine, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { checkModelHistoryError(t, w.Close()) })
				return w
			}
			assertModel := func(w *workspace.Workspace, want string) {
				t.Helper()
				if got := w.Model(); got != want {
					t.Fatalf("selected model = %q, want %q", got, want)
				}
			}
			w := open(path)
			checkModelHistoryError(t, w.Prompt(ctx, "first"))
			firstUser, firstTip := w.Entries()[0].ID, w.Head()
			checkModelHistoryError(t, w.SetModel("fixture/beta:low"))
			checkModelHistoryError(t, w.Prompt(ctx, "second"))
			secondTip := w.Head()
			checkModelHistoryError(t, w.SetModel("fixture/gamma:off"))
			checkModelHistoryError(t, w.Close())

			cfg.Model = "launch/default"
			w = open(path)
			assertModel(w, "fixture/gamma:off")
			_, err := w.NavigateTree(ctx, firstTip, transcript.TreeOptions{})
			checkModelHistoryError(t, err)
			assertModel(w, "fixture/alpha:high")
			_, err = w.NavigateTree(ctx, secondTip, transcript.TreeOptions{})
			checkModelHistoryError(t, err)
			assertModel(w, "fixture/beta:low")

			forkPath := filepath.Join(dir, "fork"+suffix)
			checkModelHistoryError(t, w.ForkSession(ctx, forkPath, firstUser, "before"))
			assertModel(w, "fixture/alpha:high")
			if len(w.Messages()) != 0 {
				t.Fatalf("fork before the first user message has context: %+v", w.Messages())
			}
			checkModelHistoryError(t, w.Close())
			w = open(forkPath)
			assertModel(w, "fixture/alpha:high")
			checkModelHistoryError(t, w.Prompt(ctx, "continue fork"))
			if requested != "fixture/alpha:high" {
				t.Fatalf("request model = %q", requested)
			}
		})
	}
}

func checkModelHistoryError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
