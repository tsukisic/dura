package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/internal/procmanager"
)

func TestReadOnlyBackgroundKeepsPrivateTmpUntilExit(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root := t.TempDir()
	policy := ReadOnlySandboxPolicy(root, nil)
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewOSSandboxRunner(norm)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := NewRestrictedHostBackendWithSandbox(root, true, runner, policy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := backend.Close(); err != nil {
			t.Error(err)
		}
	})
	tools, err := NewWithBackend(backend, []string{"bash"})
	if err != nil {
		t.Fatal(err)
	}
	processes := procmanager.New(nil)
	t.Cleanup(func() {
		if err := processes.Stop(context.WithoutCancel(t.Context()), "root", nil); err != nil {
			t.Error(err)
		}
	})
	tools = WithBackground(tools, backend, ProcessScope{
		Manager: processes, RootID: func() string { return "root" }, WorkDir: root, Sandbox: "read-only",
	})
	command := `printf '%s\n' "$TMPDIR"; printf private >"$TMPDIR/marker" || exit 1; if (printf denied >workspace-file) 2>/dev/null; then exit 2; fi; exec sleep 30`
	arguments, err := json.Marshal(map[string]any{"command": command, "background": true})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := tools[0].Execute(t.Context(), arguments, nil)
	if err != nil {
		t.Fatal(err)
	}
	var res procmanager.Result
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatal(err)
	}
	if res.Status != procmanager.Running {
		t.Fatalf("start: %+v", res)
	}
	tmp := strings.TrimSpace(res.Output)
	if !strings.HasPrefix(filepath.Base(tmp), "dura-ro-tmp-") {
		t.Fatalf("private TMPDIR: %q", tmp)
	}
	marker, err := os.ReadFile(filepath.Join(tmp, "marker"))
	if err != nil || string(marker) != "private" {
		t.Fatalf("running sandbox marker: %q, %v", marker, err)
	}
	if _, err := os.Stat(filepath.Join(root, "workspace-file")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read-only background wrote into workspace: %v", err)
	}
	if _, err := processes.Kill(t.Context(), "root", res.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("private TMPDIR after settlement: %v", err)
	}
}
