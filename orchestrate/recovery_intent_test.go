package orchestrate

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/filejournal"
	"github.com/tsukisic/gopi/sdk"
)

// TestParentAndChildStaleIntentRollback verifies both leasedParentTool and
// guardedSubagentFileTool rollback a file that was modified before receipt
// settlement (simulating crash between file write and receipt commit).
func TestParentAndChildStaleIntentRollback(t *testing.T) {
	ctx := t.Context()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("parent_leased_intent_rollback", func(t *testing.T) {
		target := filepath.Join(canonWork, "parent.txt")
		if err := os.WriteFile(target, []byte("original-parent\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		mgr := NewTreeManager(TreeConfig{
			Pool:       NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeExecute}),
			WorkDir:    canonWork,
			ParentMode: "host",
			MaxDepth:   1,
		})
		s, err := durablesession.OpenMemoryWithOptions(ctx, sdk.Config{
			Model:    "m",
			Provider: &scriptedTreeProvider{},
		}, mgr.SessionOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		j, err := filejournal.Open(canonWork, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		raw, err := codingtools.New(canonWork, []string{"write"})
		if err != nil {
			t.Fatal(err)
		}
		wrapped := WrapParentTools(filejournal.Wrap(raw, j), mgr, canonWork)
		rec := wrapped[0].(containedTool).ToolRecovery()
		args := json.RawMessage(`{"path":"parent.txt","content":"dirty-parent\n"}`)
		snapRef, err := rec.Prepare(ctx, "k1", args)
		if err != nil {
			t.Fatal(err)
		}
		// Simulate file modified on disk, then crash before receipt commit.
		if err := os.WriteFile(target, []byte("dirty-parent\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := rec.Recover(ctx, durable.ToolIntent{Arguments: args, SnapshotRef: snapRef}); err != nil {
			t.Fatalf("parent Recover failed: %v", err)
		}
		rec.Cleanup(ctx, snapRef)
		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "original-parent\n" {
			t.Fatalf("parent file after rollback = %q, want original-parent\\n", string(got))
		}
	})

	t.Run("child_confined_intent_rollback", func(t *testing.T) {
		target := filepath.Join(canonWork, "child.txt")
		if err := os.WriteFile(target, []byte("original-child\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		backend, err := newConfinedSubagentBackend(canonWork, false)
		if err != nil {
			t.Fatal(err)
		}
		built, err := codingtools.NewWithBackend(backend, []string{"write"})
		if err != nil {
			t.Fatal(err)
		}
		j, err := filejournal.Open(canonWork, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		wrapped := wrapSubagentJournalTools(built, backend, j)
		rec := wrapped[0].(containedTool).ToolRecovery()
		args := json.RawMessage(`{"path":"child.txt","content":"dirty-child\n"}`)
		snapRef, err := rec.Prepare(ctx, "k2", args)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("dirty-child\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := rec.Recover(ctx, durable.ToolIntent{Arguments: args, SnapshotRef: snapRef}); err != nil {
			t.Fatalf("child Recover failed: %v", err)
		}
		rec.Cleanup(ctx, snapRef)
		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "original-child\n" {
			t.Fatalf("child file after rollback = %q, want original-child\\n", string(got))
		}
	})
}

type scriptedTreeProvider struct{}

func (p *scriptedTreeProvider) Stream(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
	return agent.Reply{}, nil
}
