package toolruntime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
)

type fakeMCPTool struct {
	name     string
	readOnly bool
}

func (f *fakeMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: f.name, Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (f *fakeMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: f.name}}, nil
}
func (f *fakeMCPTool) IsReadOnly() bool { return f.readOnly }

type fakeRunner struct {
	kind   string
	closed atomic.Int32
}

func (r *fakeRunner) Kind() string { return r.kind }
func (r *fakeRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{Output: "ok-" + r.kind, ExitCode: 0}, nil
}
func (r *fakeRunner) Close() error {
	r.closed.Add(1)
	return nil
}

func toolNames(tools []agent.Tool) []string {
	out := make([]string, len(tools))
	for i, t := range tools {
		out[i] = t.Spec().Name
	}
	return out
}

func TestDangerFullAccessUnified7ToolsAndMissingRgFdBehavior(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "alpha.txt"), []byte("needle-line\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Preserve codingtools.New(cwd, nil) returning 4 default tools for SDK callers.
	raw4, err := codingtools.New(cwd, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := toolNames(raw4); !slices.Equal(got, []string{"read", "bash", "edit", "write"}) {
		t.Fatalf("codingtools.New(cwd, nil) = %v, want 4 defaults", got)
	}

	// Empty PATH: danger-full-access toolset must NOT drift from the 7 canonical tools.
	t.Setenv("PATH", "")

	eff := policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxDangerFullAccess,
		SandboxBackend: policy.BackendOS,
	}
	cand, err := Build(ctx, BuildRequest{
		CWD:    cwd,
		Policy: eff,
		Source: "cli",
	})
	if err != nil {
		t.Fatalf("Build danger-full-access: %v", err)
	}
	defer cand.Cleanup()

	want7 := []string{"read", "bash", "edit", "write", "grep", "find", "ls"}
	if got := toolNames(cand.Tools); !slices.Equal(got, want7) {
		t.Fatalf("danger-full-access tools = %v, want %v", got, want7)
	}
	if !slices.Equal(cand.AllowedBuiltins, want7) {
		t.Fatalf("AllowedBuiltins = %v, want %v", cand.AllowedBuiltins, want7)
	}

	byName := make(map[string]agent.Tool, len(cand.Tools))
	for _, tl := range cand.Tools {
		byName[tl.Spec().Name] = tl
	}

	// Without rg on PATH, invoking grep returns an explicit error.
	if _, err := byName["grep"].Execute(ctx, json.RawMessage(`{"pattern":"needle"}`), nil); err == nil || !strings.Contains(err.Error(), "rg") {
		t.Fatalf("grep without rg: got err=%v, want explicit rg error", err)
	}

	// Without fd/fdfind on PATH, find falls back to pure-Go walk and finds alpha.txt.
	findBlocks, err := byName["find"].Execute(ctx, json.RawMessage(`{"pattern":"*.txt"}`), nil)
	if err != nil || len(findBlocks) == 0 || !strings.Contains(findBlocks[0].Text, "alpha.txt") {
		t.Fatalf("find fallback without fd: blocks=%+v err=%v", findBlocks, err)
	}

	// ls uses os.ReadDir directly and works with empty PATH.
	lsBlocks, err := byName["ls"].Execute(ctx, json.RawMessage(`{}`), nil)
	if err != nil || len(lsBlocks) == 0 || !strings.Contains(lsBlocks[0].Text, "alpha.txt") {
		t.Fatalf("ls without PATH: blocks=%+v err=%v", lsBlocks, err)
	}

	// With sandbox policy present (workspace-write), find and grep dispatch to pure-Go
	// sandboxFind/sandboxGrep and succeed even when PATH is empty (no rg/fd).
	sbRunner := &fakeRunner{kind: "os"}
	sbCand, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:        policy.PolicySnapshotVersion,
			SandboxMode:    policy.SandboxWorkspaceWrite,
			SandboxBackend: policy.BackendOS,
		},
		Source: "cli",
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return sbRunner, nil
		},
	})
	if err != nil {
		t.Fatalf("Build workspace-write: %v", err)
	}
	defer sbCand.Cleanup()

	sbByName := make(map[string]agent.Tool, len(sbCand.Tools))
	for _, tl := range sbCand.Tools {
		sbByName[tl.Spec().Name] = tl
	}
	sbGrep, err := sbByName["grep"].Execute(ctx, json.RawMessage(`{"pattern":"needle"}`), nil)
	if err != nil || len(sbGrep) == 0 || !strings.Contains(sbGrep[0].Text, "needle-line") {
		t.Fatalf("sandboxGrep without PATH: blocks=%+v err=%v", sbGrep, err)
	}
	sbFind, err := sbByName["find"].Execute(ctx, json.RawMessage(`{"pattern":"*.txt"}`), nil)
	if err != nil || len(sbFind) == 0 || !strings.Contains(sbFind[0].Text, "alpha.txt") {
		t.Fatalf("sandboxFind without PATH: blocks=%+v err=%v", sbFind, err)
	}
}

func TestReadOnlyMCPFilterAndTreeRuntimePolicyMapping(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()

	ro1 := &fakeMCPTool{name: "mcp__ro_1", readOnly: true}
	rw := &fakeMCPTool{name: "mcp__rw", readOnly: false}
	ro2 := &fakeMCPTool{name: "mcp__ro_2", readOnly: true}
	allMCP := []agent.Tool{ro1, rw, ro2}

	filtered := mcpclient.FilterReadOnlyTools(allMCP)
	if len(filtered) != 2 || filtered[0] != ro1 || filtered[1] != ro2 {
		t.Fatalf("FilterReadOnlyTools did not preserve original objects/order: %+v", filtered)
	}

	effRO := policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxReadOnly,
		SandboxBackend: policy.BackendOS,
	}
	candRO, err := Build(ctx, BuildRequest{
		CWD:      cwd,
		Policy:   effRO,
		MCPTools: allMCP,
	})
	if err != nil {
		t.Fatalf("Build read-only: %v", err)
	}
	defer candRO.Cleanup()

	if got := toolNames(candRO.Tools); !slices.Equal(got, []string{"read", "grep", "find", "ls", "mcp__ro_1", "mcp__ro_2"}) {
		t.Fatalf("read-only tools = %v", got)
	}
	if candRO.Tools[4] != ro1 || candRO.Tools[5] != ro2 {
		t.Fatalf("read-only MCP tools were not preserved by identity")
	}

	// TreeRuntimePolicy preserves nil vs non-nil empty whitelist and drives EnableV3Roles from AgentsEnabled.
	tpNil := TreeRuntimePolicy(effRO, nil)
	if tpNil.ParentAllowedTools != nil {
		t.Fatalf("expected nil ParentAllowedTools, got %#v", tpNil.ParentAllowedTools)
	}
	if tpNil.EnableV3Roles || tpNil.SchemaVersion != 1 {
		t.Fatalf("AgentsEnabled=false should yield EnableV3Roles=false SchemaVersion=1, got %+v", tpNil)
	}
	tpEmpty := TreeRuntimePolicy(effRO, []string{})
	if tpEmpty.ParentAllowedTools == nil || len(tpEmpty.ParentAllowedTools) != 0 {
		t.Fatalf("expected non-nil empty ParentAllowedTools, got %#v", tpEmpty.ParentAllowedTools)
	}

	// Verify danger-full-access parent (7 builtins) synced to TreeManager lets
	// explorer keep grep/find/ls, while host subagent has no bash and worker has bash.
	effDFA := policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxDangerFullAccess,
		SandboxBackend: policy.BackendOS,
		AgentsEnabled:  true,
	}
	treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		WorkDir: cwd,
	})
	candDFA, err := Build(ctx, BuildRequest{
		CWD:             cwd,
		Policy:          effDFA,
		TreeManager:     treeMgr,
		EnableSubagents: true,
		MCPTools:        allMCP,
	})
	if err != nil {
		t.Fatalf("Build danger-full-access with treeMgr: %v", err)
	}
	defer candDFA.Cleanup()
	SyncTreeManager(treeMgr, nil, "test-model", cwd, effDFA, candDFA.AllowedBuiltins, allMCP)

	tp := TreeRuntimePolicy(effDFA, candDFA.AllowedBuiltins)
	if !tp.EnableV3Roles || tp.SchemaVersion != 3 {
		t.Fatalf("AgentsEnabled=true should yield EnableV3Roles=true SchemaVersion=3, got %+v", tp)
	}
	for _, want := range []string{"read", "grep", "find", "ls"} {
		if !slices.Contains(tp.ParentAllowedTools, want) {
			t.Fatalf("danger-full-access ParentAllowedTools missing %q (would strip explorer): %v", want, tp.ParentAllowedTools)
		}
	}
}

func TestCandidateLifecycleCleanupAndTakeResources(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()

	// 1. Prepare failure cleans up owned ephemeral journal temp dir.
	var createdTempDir string
	_, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:        policy.PolicySnapshotVersion,
			SandboxMode:    policy.SandboxWorkspaceWrite,
			SandboxBackend: policy.BackendOS,
		},
		ProtectJournalDir: true,
		OpenJournal: func(dir string) (*filejournal.Journal, string, bool, error) {
			tmp, err := os.MkdirTemp("", "tr-fail-journal-*")
			if err != nil {
				return nil, "", false, err
			}
			createdTempDir = tmp
			j, err := filejournal.Open(dir, tmp)
			if err != nil {
				_ = os.RemoveAll(tmp)
				return nil, "", false, err
			}
			return j, tmp, true, nil
		},
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return nil, errors.New("sandbox runner boom")
		},
	})
	if err == nil {
		t.Fatal("expected Build to fail when SandboxRunner returns error")
	}
	if _, statErr := os.Stat(createdTempDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected failed prepare to remove owned journal temp dir %s, stat err=%v", createdTempDir, statErr)
	}

	// 2. Uncommitted candidate Cleanup closes runner & removes owned temp dir;
	//    live old runner remains untouched and usable.
	liveRunner := &fakeRunner{kind: "live"}
	candRunner := &fakeRunner{kind: "cand"}
	candTmp, err := os.MkdirTemp("", "tr-uncommitted-journal-*")
	if err != nil {
		t.Fatal(err)
	}
	cand, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:        policy.PolicySnapshotVersion,
			SandboxMode:    policy.SandboxWorkspaceWrite,
			SandboxBackend: policy.BackendOS,
		},
		ProtectJournalDir: true,
		OpenJournal: func(dir string) (*filejournal.Journal, string, bool, error) {
			j, err := filejournal.Open(dir, candTmp)
			return j, candTmp, true, err
		},
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return candRunner, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cand.Cleanup()
	if candRunner.closed.Load() != 1 {
		t.Fatalf("expected uncommitted candidate runner closed once, got %d", candRunner.closed.Load())
	}
	if _, statErr := os.Stat(candTmp); !os.IsNotExist(statErr) {
		t.Fatalf("expected uncommitted candidate temp dir %s removed, err=%v", candTmp, statErr)
	}
	if liveRunner.closed.Load() != 0 {
		t.Fatalf("live runner was closed unexpectedly")
	}

	// 3. After TakeResources, Cleanup is a no-op and caller owns backend + temp dir.
	committedRunner := &fakeRunner{kind: "committed"}
	committedTmp, err := os.MkdirTemp("", "tr-committed-journal-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(committedTmp)

	cand2, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:        policy.PolicySnapshotVersion,
			SandboxMode:    policy.SandboxWorkspaceWrite,
			SandboxBackend: policy.BackendOS,
		},
		ProtectJournalDir: true,
		OpenJournal: func(dir string) (*filejournal.Journal, string, bool, error) {
			j, err := filejournal.Open(dir, committedTmp)
			return j, committedTmp, true, err
		},
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return committedRunner, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	backend, journal, tempDir, owned := cand2.TakeResources()
	cand2.Cleanup()
	if committedRunner.closed.Load() != 0 {
		t.Fatalf("Cleanup closed committed runner after TakeResources")
	}
	if backend == nil || journal == nil || tempDir != committedTmp || !owned {
		t.Fatalf("TakeResources returned unexpected ownership: backend=%v journal=%v tempDir=%q owned=%v", backend, journal, tempDir, owned)
	}
	if _, statErr := os.Stat(committedTmp); statErr != nil {
		t.Fatalf("Cleanup deleted committed temp dir %s: %v", committedTmp, statErr)
	}
	_ = backend.Close()
}
