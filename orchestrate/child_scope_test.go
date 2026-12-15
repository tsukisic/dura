package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/codingtools"
)

func TestNarrowChildPolicy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct {
		name                  string
		parent, request, want subagentPolicy
		fail                  bool
	}{
		{"default", subagentPolicy{dangerFullAccess, true}, subagentPolicy{}, subagentPolicy{readOnly, false}, false},
		{"writable offline", subagentPolicy{dangerFullAccess, true}, subagentPolicy{workspaceWrite, false}, subagentPolicy{workspaceWrite, false}, false},
		{"inherit shell access", subagentPolicy{dangerFullAccess, true}, subagentPolicy{"inherit", false}, subagentPolicy{dangerFullAccess, false}, false},
		{"explicit network", subagentPolicy{workspaceWrite, true}, subagentPolicy{workspaceWrite, true}, subagentPolicy{workspaceWrite, true}, false},
		{"network escalation", subagentPolicy{workspaceWrite, false}, subagentPolicy{workspaceWrite, true}, subagentPolicy{}, true},
		{"read-only network", subagentPolicy{dangerFullAccess, true}, subagentPolicy{readOnly, true}, subagentPolicy{}, true},
		{"sandbox escalation", subagentPolicy{readOnly, false}, subagentPolicy{workspaceWrite, false}, subagentPolicy{}, true},
		{"explicit danger", subagentPolicy{dangerFullAccess, true}, subagentPolicy{dangerFullAccess, false}, subagentPolicy{}, true},
		{"invalid parent", subagentPolicy{"invalid", true}, subagentPolicy{}, subagentPolicy{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := narrow(tc.parent, tc.request)
			if (err != nil) != tc.fail || got != tc.want {
				t.Fatalf("narrow = %+v, %v, want %+v, fail=%v", got, err, tc.want, tc.fail)
			}
		})
	}

	cfg := NewTreeManager(TreeConfig{WorkDir: t.TempDir(), ParentSandboxMode: dangerFullAccess, ParentNetworkAccess: true}).config()
	tool := NewTreeManager(cfg).spawnTool(callerScope{}).Spec()
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal(tool.Parameters, &schema); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"prompt", "id", "work_dir", "sandbox", "network", "wait"} {
		if _, ok := schema.Properties[name]; !ok {
			t.Errorf("missing %q in spawn schema", name)
		}
	}
	if len(schema.Properties) != 6 {
		t.Fatalf("unexpected spawn schema %s", tool.Parameters)
	}

	state := SubagentTreeState{Agents: map[string]SubagentRecord{
		"child": {ID: "child", Depth: 1, Sandbox: workspaceWrite, Network: true},
	}}
	if _, _, err := childCeiling(state, cfg, "child"); err != nil {
		t.Fatal(err)
	}
	cfg.ParentNetworkAccess = false
	if _, _, err := childCeiling(state, cfg, "child"); err == nil {
		t.Fatal("persisted network access survived parent downgrade")
	}
	cfg.ParentSandboxMode = readOnly
	if _, _, err := childCeiling(state, cfg, "child"); err == nil {
		t.Fatal("persisted write access survived parent downgrade")
	}
	if _, err := validateChildWorkDir(t.Context(), cfg.WorkDir, "../"); err == nil {
		t.Fatal("work_dir escaped parent")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := validateChildWorkDir(cancelled, cfg.WorkDir, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled work_dir resolution = %v", err)
	}
}

func TestChildToolCatalogRespectsParentCeiling(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root := t.TempDir()
	rec := SubagentRecord{ID: "child", Depth: 1, WorkDir: root, Sandbox: workspaceWrite}
	mgr := NewTreeManager(TreeConfig{
		WorkDir: root, ParentSandboxMode: dangerFullAccess,
		ParentAllowedTools: []string{"read"},
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			t.Error("disallowed bash started a runner")
			return nil, codingtools.ErrSandboxUnavailable
		},
	})
	records := map[string]SubagentRecord{rec.ID: rec}
	tools, closeTools, err := mgr.BuildChildToolCatalog(t.Context(), records, rec.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeTools(); err != nil {
			t.Error(err)
		}
	}()
	if len(tools) != 1 || tools[0].Spec().Name != "read" {
		t.Fatalf("child exceeded parent tools: %v", tools)
	}

	lease, err := writeLeasePathForSubagent(mgr.config(), dangerFullAccess, filepath.Join(root, "child"))
	canonicalRoot, canonErr := filepath.EvalSymlinks(root)
	if err != nil || canonErr != nil || lease != canonicalRoot {
		t.Fatalf("inherited full access lease = %q, want root %q: %v", lease, canonicalRoot, errors.Join(err, canonErr))
	}
	mgr.UpdateRuntimePolicy(TreeRuntimePolicy{ParentSandboxMode: readOnly})
	if _, _, err := mgr.BuildChildToolCatalog(t.Context(), records, rec.ID); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("recovery catalog after parent downgrade = %v", err)
	}
}
