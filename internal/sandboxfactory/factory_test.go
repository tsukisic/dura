package sandboxfactory

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/filejournal"
)

func TestConcurrentScopedJournalRecovery(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	root := t.TempDir()
	j, err := filejournal.Open(root, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"root", "child-a", "child-b"} {
		t.Run(name, func(t *testing.T) {
			workDir := root
			if name != "root" {
				workDir = filepath.Join(root, name)
				if err := os.Mkdir(workDir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			target := filepath.Join(workDir, "note")
			if err := os.WriteFile(target, []byte(name), 0o600); err != nil {
				t.Fatal(err)
			}
			p := codingtools.WorkspaceWriteSandboxPolicy(workDir, false, nil)
			r, err := Build(ctx, Config{Policy: p, Names: []string{"edit"}, Journal: j})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := r.Backend.Close(); err != nil {
					t.Error(err)
				}
			})
			t.Parallel()
			recoverFile := r.Tools[0].(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
			args := json.RawMessage(`{"path":"note","content":"dirty"}`)
			ref, err := recoverFile.Prepare(ctx, name, args)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Tools[0].Execute(ctx, args, nil); err != nil {
				t.Fatal(err)
			}
			if err := recoverFile.Recover(ctx, durable.ToolIntent{Arguments: args, SnapshotRef: ref}); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(target)
			if err != nil || string(got) != name {
				t.Fatalf("scoped recovery of %s = %q, %v", target, got, err)
			}
			recoverFile.Cleanup(ctx, ref)
		})
	}
}
