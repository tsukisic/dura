package toolruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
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
	"github.com/tsukisic/dura/provider"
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

func TestDangerFullAccessThreeTools(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cand, err := Build(t.Context(), BuildRequest{
		CWD:    t.TempDir(),
		Policy: policy.EffectivePolicy{SandboxMode: policy.SandboxDangerFullAccess},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cand.Cleanup()
	wantTools := []string{"read", "edit", "bash", UpdatePlanToolName}
	wantBuiltins := []string{"read", "edit", "bash"}
	if !slices.Equal(toolNames(cand.Tools), wantTools) || !slices.Equal(cand.AllowedBuiltins, wantBuiltins) {
		t.Fatalf("tools = %v, builtins = %v, want tools=%v builtins=%v", toolNames(cand.Tools), cand.AllowedBuiltins, wantTools, wantBuiltins)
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
		Version:     policy.PolicySnapshotVersion,
		SandboxMode: policy.SandboxReadOnly,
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

	if got := toolNames(candRO.Tools); !slices.Equal(got, []string{"read", "bash", UpdatePlanToolName, "mcp__ro_1", "mcp__ro_2"}) {
		t.Fatalf("read-only tools = %v", got)
	}
	if candRO.Tools[3] != ro1 || candRO.Tools[4] != ro2 {
		t.Fatalf("read-only MCP tools were not preserved by identity")
	}

	// TreeRuntimePolicy preserves nil vs non-nil empty whitelist.
	tpNil := TreeRuntimePolicy(effRO, nil)
	if tpNil.ParentAllowedTools != nil {
		t.Fatalf("expected nil ParentAllowedTools, got %#v", tpNil.ParentAllowedTools)
	}

	tpEmpty := TreeRuntimePolicy(effRO, []string{})
	if tpEmpty.ParentAllowedTools == nil || len(tpEmpty.ParentAllowedTools) != 0 {
		t.Fatalf("expected non-nil empty ParentAllowedTools, got %#v", tpEmpty.ParentAllowedTools)
	}

	// Verify danger-full-access parent builtins sync to the TreeManager.
	effDFA := policy.EffectivePolicy{
		Version:       policy.PolicySnapshotVersion,
		SandboxMode:   policy.SandboxDangerFullAccess,
		AgentsEnabled: true,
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

	for _, want := range []string{"read", "bash"} {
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
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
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
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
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
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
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

func TestWorkspaceWriteCandidateRejectsMissingRunner(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cand, err := Build(t.Context(), BuildRequest{
		CWD:    t.TempDir(),
		Policy: policy.EffectivePolicy{SandboxMode: policy.SandboxWorkspaceWrite},
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return nil, nil
		},
	})
	if cand != nil || !errors.Is(err, codingtools.ErrSandboxUnavailable) {
		t.Fatalf("Build(workspace-write without runner) = (%+v, %v)", cand, err)
	}
}

type fakeNamedMCPTool struct {
	server   string
	remote   string
	readOnly bool
}

func (f *fakeNamedMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        f.server + "__" + f.remote,
		Description: "named MCP tool " + f.remote,
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (f *fakeNamedMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: f.server + "/" + f.remote}}, nil
}

func (f *fakeNamedMCPTool) IsReadOnly() bool   { return f.readOnly }
func (f *fakeNamedMCPTool) RemoteName() string { return f.remote }
func (f *fakeNamedMCPTool) ServerName() string { return f.server }

func TestReservedBuiltinToolNamesIncludesDeferredProxy(t *testing.T) {
	reserved := ReservedBuiltinToolNames()
	for _, want := range []string{mcpclient.DeferredToolSearchName, mcpclient.DeferredToolCallName} {
		if !slices.Contains(reserved, want) {
			t.Fatalf("ReservedBuiltinToolNames missing %q: %v", want, reserved)
		}
	}
}

func TestBuildDeferredMCPProxyAcrossModeSwitches(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()

	// Build a raw MCP catalog containing:
	// - small server (3 tools: 2 RO, 1 RW) -> stays Eager
	// - large server (10 tools: 2 RO, 8 RW) -> folds into deferred proxy
	var rawMCP []agent.Tool
	rawMCP = append(rawMCP,
		&fakeNamedMCPTool{server: "small", remote: "ro_a", readOnly: true},
		&fakeNamedMCPTool{server: "small", remote: "rw_a", readOnly: false},
		&fakeNamedMCPTool{server: "small", remote: "ro_b", readOnly: true},
	)
	for i := 1; i <= 10; i++ {
		rawMCP = append(rawMCP, &fakeNamedMCPTool{
			server:   "large",
			remote:   fmt.Sprintf("op_%02d", i),
			readOnly: i <= 2,
		})
	}

	type versioned interface{ DurableToolVersion() string }

	// 1. workspace-write: small stays eager (3 tools), large folds into writable proxy.
	candWW, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxWorkspaceWrite,
		},
		MCPTools: rawMCP,
		SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &fakeRunner{kind: "os"}, nil
		},
	})
	if err != nil {
		t.Fatalf("Build workspace-write: %v", err)
	}
	defer candWW.Cleanup()

	wwNames := toolNames(candWW.Tools)
	for _, want := range []string{"small__ro_a", "small__rw_a", "small__ro_b", "mcp_tool_search", "mcp_tool_call"} {
		if !slices.Contains(wwNames, want) {
			t.Fatalf("workspace-write missing %q: %v", want, wwNames)
		}
	}
	if slices.Contains(wwNames, "large__op_01") {
		t.Fatalf("workspace-write should fold large server tools, got %v", wwNames)
	}
	var wwCall agent.Tool
	for _, tl := range candWW.Tools {
		if tl.Spec().Name == mcpclient.DeferredToolCallName {
			wwCall = tl
		}
	}
	if wwCall.(mcpclient.ReadOnlyTool).IsReadOnly() {
		t.Fatal("workspace-write mcp_tool_call must not be read-only")
	}
	if ver := wwCall.(versioned).DurableToolVersion(); !strings.HasPrefix(ver, "1/mcp/tool_call/") || strings.HasPrefix(ver, "1/mcp/tool_call/ro/") {
		t.Fatalf("workspace-write mcp_tool_call version = %q, want 1/mcp/tool_call/<digest>", ver)
	}

	// 2. read-only rebuilt from same raw MCPTools: small keeps only RO tools, large folds into RO proxy.
	candRO, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxReadOnly,
		},
		MCPTools: rawMCP,
	})
	if err != nil {
		t.Fatalf("Build read-only: %v", err)
	}
	defer candRO.Cleanup()

	roNames := toolNames(candRO.Tools)
	for _, want := range []string{"small__ro_a", "small__ro_b", "mcp_tool_search", "mcp_tool_call"} {
		if !slices.Contains(roNames, want) {
			t.Fatalf("read-only missing %q: %v", want, roNames)
		}
	}
	if slices.Contains(roNames, "small__rw_a") {
		t.Fatalf("read-only leaked writable eager tool: %v", roNames)
	}
	var roCall agent.Tool
	for _, tl := range candRO.Tools {
		if tl.Spec().Name == mcpclient.DeferredToolCallName {
			roCall = tl
		}
	}
	if !roCall.(mcpclient.ReadOnlyTool).IsReadOnly() {
		t.Fatal("read-only mcp_tool_call must report IsReadOnly() == true")
	}
	if ver := roCall.(versioned).DurableToolVersion(); !strings.HasPrefix(ver, "1/mcp/tool_call/ro/") {
		t.Fatalf("read-only mcp_tool_call version = %q, want 1/mcp/tool_call/ro/<digest>", ver)
	}
	// Attempting to call a writable deferred tool in read-only mode fails.
	if _, err := roCall.Execute(ctx, json.RawMessage(`{"server":"large","tool":"op_05"}`), nil); err == nil {
		t.Fatal("read-only mcp_tool_call executed writable deferred tool")
	}
	// Calling a read-only deferred tool succeeds.
	if blocks, err := roCall.Execute(ctx, json.RawMessage(`{"server":"large","tool":"op_01"}`), nil); err != nil || blocks[0].Text != "large/op_01" {
		t.Fatalf("read-only mcp_tool_call failed on read-only tool: blocks=%+v err=%v", blocks, err)
	}

	// 3. read-only with a large server that has 0 read-only tools exposes NEITHER meta-tool.
	var rwOnlyLarge []agent.Tool
	for i := 1; i <= 10; i++ {
		rwOnlyLarge = append(rwOnlyLarge, &fakeNamedMCPTool{
			server:   "mutonly",
			remote:   fmt.Sprintf("w_%02d", i),
			readOnly: false,
		})
	}
	candRONone, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxReadOnly,
		},
		MCPTools: rwOnlyLarge,
	})
	if err != nil {
		t.Fatalf("Build read-only zero RO deferred: %v", err)
	}
	defer candRONone.Cleanup()
	roNoneNames := toolNames(candRONone.Tools)
	if slices.Contains(roNoneNames, "mcp_tool_search") || slices.Contains(roNoneNames, "mcp_tool_call") {
		t.Fatalf("read-only with 0 RO deferred tools must omit both meta-tools: %v", roNoneNames)
	}
}

func TestReadOnlyBuildEnforcesWideReadAndDenyBlacklist(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	canonHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		t.Fatal(err)
	}
	duraHome := filepath.Join(canonHome, ".dura")
	dataDir := filepath.Join(canonHome, "dura-data")
	t.Setenv("HOME", canonHome)
	t.Setenv("DURA_HOME", duraHome)
	t.Setenv("DURA_DATA_DIR", dataDir)

	cwd := t.TempDir()
	outside := t.TempDir()
	canonOutside, err := filepath.EvalSymlinks(outside)
	if err != nil {
		t.Fatal(err)
	}
	extFile := filepath.Join(canonOutside, "ref.txt")
	homeFile := filepath.Join(canonHome, "note.txt")
	modelsFile := filepath.Join(duraHome, "models.json")
	protectedDir := filepath.Join(canonOutside, "protected")
	protectedFile := filepath.Join(protectedDir, "state.sqlite")
	for p, content := range map[string]string{
		extFile:       "EXT_READABLE_TOKEN\n",
		homeFile:      "HOME_READABLE_TOKEN\n",
		modelsFile:    "MODELS_SECRET_TOKEN\n",
		protectedFile: "PROTECTED_SECRET_TOKEN\n",
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	symToModels := filepath.Join(cwd, "sym_models.json")
	if err := os.Symlink(modelsFile, symToModels); err != nil {
		t.Fatal(err)
	}

	cand, err := Build(ctx, BuildRequest{
		CWD: cwd,
		Policy: policy.EffectivePolicy{
			Version:     policy.PolicySnapshotVersion,
			SandboxMode: policy.SandboxReadOnly,
		},
		ProtectedPaths: []string{protectedDir},
	})
	if err != nil {
		t.Fatalf("Build read-only: %v", err)
	}
	defer cand.Cleanup()

	if cand.SandboxBackend == nil || cand.SandboxBackend.SandboxPolicy() == nil {
		t.Fatal("read-only candidate must attach a ReadOnlySandboxPolicy backend")
	}
	if !cand.SandboxBackend.SandboxPolicy().AllowExternalRead {
		t.Fatal("read-only candidate policy must enable AllowExternalRead")
	}

	byName := make(map[string]agent.Tool, len(cand.Tools))
	for _, tl := range cand.Tools {
		byName[tl.Spec().Name] = tl
	}

	// Wide read works for absolute path and ~/ across read/ls/find/grep.
	for _, tc := range []struct {
		path string
		want string
	}{
		{extFile, "EXT_READABLE_TOKEN"},
		{"~/note.txt", "HOME_READABLE_TOKEN"},
	} {
		raw, _ := json.Marshal(map[string]string{"path": tc.path})
		out, err := byName["read"].Execute(ctx, raw, nil)
		if err != nil || len(out) == 0 || !strings.Contains(out[0].Text, tc.want) {
			t.Fatalf("read-only read(%q) = (%+v, %v), want %q", tc.path, out, err, tc.want)
		}
	}
	// Blacklisted and symlink-to-blacklisted targets are rejected with ErrSandboxPolicyDenied.
	for _, denied := range []string{modelsFile, "~/.dura/models.json", protectedFile, symToModels} {
		raw, _ := json.Marshal(map[string]string{"path": denied})
		if _, err := byName["read"].Execute(ctx, raw, nil); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
			t.Errorf("read-only read(%q) = %v, want ErrSandboxPolicyDenied", denied, err)
		}
	}
}

func TestReadOnlyBashRunnerAndUnsupportedFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	runner := &fakeRunner{kind: "readonly-test"}
	for _, unavailable := range []bool{false, true} {
		cand, err := Build(t.Context(), BuildRequest{
			CWD:    t.TempDir(),
			Policy: policy.EffectivePolicy{SandboxMode: policy.SandboxReadOnly},
			SandboxRunner: func(_ policy.EffectivePolicy, norm codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
				if !norm.ReadOnly || norm.AllowNetwork || len(norm.WritableRoots) != 0 {
					t.Fatalf("read-only runner policy = %+v", norm)
				}
				if unavailable {
					return nil, fmt.Errorf("missing runner: %w", codingtools.ErrSandboxUnsupported)
				}
				return runner, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cand.Cleanup)
		if unavailable {
			if !cand.ReadOnlySandboxUnavailable || !slices.Equal(toolNames(cand.Tools), []string{"read", UpdatePlanToolName}) {
				t.Fatalf("fallback tools = %v, unavailable = %t", toolNames(cand.Tools), cand.ReadOnlySandboxUnavailable)
			}
			continue
		}
		if !slices.Equal(toolNames(cand.Tools), []string{"read", "bash", UpdatePlanToolName}) {
			t.Fatalf("read-only tools = %v", toolNames(cand.Tools))
		}
		bash := cand.Tools[1]
		if bash.(agent.ReplaySafeTool).ReplaySafe() {
			t.Fatal("read-only bash must remain ReplayUnsafe")
		}
		blocks, err := bash.Execute(t.Context(), json.RawMessage(`{"command":"true"}`), nil)
		if err != nil || len(blocks) == 0 || !strings.Contains(blocks[0].Text, "ok-readonly-test") {
			t.Fatalf("read-only bash did not use runner: %v, err = %v", blocks, err)
		}
	}
}

func TestSandboxedReadReturnsPNGAndAuthorizesFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	filename := "Capture’s 4.20.22\u202fPM.png"
	full := filepath.Join(cwd, filename)
	file, err := os.Create(full)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(png.Encode(file, image.NewRGBA(image.Rect(0, 0, 1, 1))), file.Close()); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []policy.SandboxMode{policy.SandboxWorkspaceWrite, policy.SandboxReadOnly} {
		for _, deny := range []bool{false, true} {
			req := BuildRequest{
				CWD:    cwd,
				Policy: policy.EffectivePolicy{SandboxMode: mode},
				SandboxRunner: func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
					return &fakeRunner{kind: "os"}, nil
				},
			}
			if deny {
				req.ProtectedPaths = []string{full}
			}
			cand, err := Build(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(cand.Cleanup)
			blocks, err := cand.Tools[0].Execute(t.Context(), json.RawMessage(`{"path":"Capture's 4.20.22 PM.png"}`), nil)
			if deny {
				if !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
					t.Fatalf("%s fallback to a denied path = %v", mode, err)
				}
				continue
			}
			if err != nil || !slices.ContainsFunc(blocks, func(b agent.Block) bool {
				return b.Type == "image" && b.MIMEType == "image/png" && b.Data != ""
			}) {
				t.Fatalf("%s read PNG = %+v, err = %v", mode, blocks, err)
			}
		}
	}
}

func TestConnectExplicitMCPZeroToolsDiagnostic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req["id"] != nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": map[string]any{"protocolVersion": "2025-03-26", "tools": []any{}}})
		}
	}))
	defer srv.Close()
	mgr, err := ConnectMCP(t.Context(), policy.ResolvedConfig{Policy: policy.EffectivePolicy{MCPURL: srv.URL}}, nil, provider.Model{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()
	_, ok := mgr.Client("mcp-url")
	if diags := mgr.Diagnostics(); !ok || len(diags) != 1 || diags[0].Server != srv.URL || diags[0].Stage != "list_tools" || !strings.Contains(diags[0].Error(), "0 tools") {
		t.Fatalf("diagnostics = %+v, attached = %t", diags, ok)
	}
}

func TestBuildUpdatePlanAcrossModesAndFilters(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	cwd := t.TempDir()
	fakeSandbox := func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
		return &fakeRunner{kind: "os"}, nil
	}

	// Default builds across all sandbox modes include update_plan exactly once
	// while keeping AllowedBuiltins strictly codingtools-only.
	for _, mode := range []policy.SandboxMode{
		policy.SandboxReadOnly,
		policy.SandboxWorkspaceWrite,
		policy.SandboxDangerFullAccess,
	} {
		t.Run("default_"+string(mode), func(t *testing.T) {
			cand, err := Build(ctx, BuildRequest{
				CWD:           cwd,
				Policy:        policy.EffectivePolicy{SandboxMode: mode},
				SandboxRunner: fakeSandbox,
			})
			if err != nil {
				t.Fatalf("Build(%s): %v", mode, err)
			}
			defer cand.Cleanup()
			names := toolNames(cand.Tools)
			count := 0
			for _, name := range names {
				if name == UpdatePlanToolName {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("mode %s update_plan count = %d in %v, want 1", mode, count, names)
			}
			if slices.Contains(cand.AllowedBuiltins, UpdatePlanToolName) {
				t.Fatalf("AllowedBuiltins must exclude %s: %v", UpdatePlanToolName, cand.AllowedBuiltins)
			}
		})
	}

	// Filter permutations.
	filterCases := []struct {
		name         string
		filter       policy.ToolFilter
		wantPlan     bool
		wantTools    []string
		wantBuiltins []string
	}{
		{
			name:         "no_tools",
			filter:       policy.ToolFilter{NoTools: true},
			wantPlan:     false,
			wantTools:    []string{},
			wantBuiltins: nil,
		},
		{
			name:         "no_builtins",
			filter:       policy.ToolFilter{NoBuiltins: true},
			wantPlan:     false,
			wantTools:    []string{},
			wantBuiltins: nil,
		},
		{
			name:         "exclude_exact",
			filter:       policy.ToolFilter{ExcludeTools: []string{UpdatePlanToolName}},
			wantPlan:     false,
			wantTools:    []string{"read", "edit", "bash"},
			wantBuiltins: []string{"read", "edit", "bash"},
		},
		{
			name:         "exclude_glob",
			filter:       policy.ToolFilter{ExcludeTools: []string{"update_*"}},
			wantPlan:     false,
			wantTools:    []string{"read", "edit", "bash"},
			wantBuiltins: []string{"read", "edit", "bash"},
		},
		{
			name:         "explicit_without_plan",
			filter:       policy.ToolFilter{ToolsExplicit: true, Tools: []string{"read"}},
			wantPlan:     false,
			wantTools:    []string{"read"},
			wantBuiltins: []string{"read"},
		},
		{
			name:         "explicit_only_plan",
			filter:       policy.ToolFilter{ToolsExplicit: true, Tools: []string{UpdatePlanToolName}},
			wantPlan:     true,
			wantTools:    []string{UpdatePlanToolName},
			wantBuiltins: []string{},
		},
		{
			name:         "explicit_read_and_plan",
			filter:       policy.ToolFilter{ToolsExplicit: true, Tools: []string{"read", UpdatePlanToolName}},
			wantPlan:     true,
			wantTools:    []string{"read", UpdatePlanToolName},
			wantBuiltins: []string{"read"},
		},
		{
			name:         "delta_remove_plan",
			filter:       policy.ToolFilter{Tools: []string{"-" + UpdatePlanToolName}},
			wantPlan:     false,
			wantTools:    []string{"read", "edit", "bash"},
			wantBuiltins: []string{"read", "edit", "bash"},
		},
		{
			name:         "delta_remove_bash_keeps_plan",
			filter:       policy.ToolFilter{Tools: []string{"-bash"}},
			wantPlan:     true,
			wantTools:    []string{"read", "edit", UpdatePlanToolName},
			wantBuiltins: []string{"read", "edit"},
		},
		{
			name:         "wildcard_all_includes_plan",
			filter:       policy.ToolFilter{ToolsExplicit: true, Tools: []string{"*"}},
			wantPlan:     true,
			wantTools:    []string{"read", "edit", "bash", UpdatePlanToolName},
			wantBuiltins: []string{"read", "edit", "bash"},
		},
	}

	for _, tc := range filterCases {
		t.Run(tc.name, func(t *testing.T) {
			cand, err := Build(ctx, BuildRequest{
				CWD: cwd,
				Policy: policy.EffectivePolicy{
					SandboxMode: policy.SandboxWorkspaceWrite,
					ToolFilter:  tc.filter,
				},
				SandboxRunner: fakeSandbox,
			})
			if err != nil {
				t.Fatalf("Build(%s): %v", tc.name, err)
			}
			defer cand.Cleanup()
			gotTools := toolNames(cand.Tools)
			if got := slices.Contains(gotTools, UpdatePlanToolName); got != tc.wantPlan {
				t.Fatalf("contains(%s) = %t, want %t (tools=%v)", UpdatePlanToolName, got, tc.wantPlan, gotTools)
			}
			if !slices.Equal(gotTools, tc.wantTools) {
				t.Fatalf("tools = %v, want %v", gotTools, tc.wantTools)
			}
			if !slices.Equal(cand.AllowedBuiltins, tc.wantBuiltins) {
				t.Fatalf("AllowedBuiltins = %v, want %v", cand.AllowedBuiltins, tc.wantBuiltins)
			}
		})
	}

	// ExtraTools providing a custom update_plan must not produce a duplicate.
	t.Run("no_duplicate_with_extra_tools", func(t *testing.T) {
		cand, err := Build(ctx, BuildRequest{
			CWD:           cwd,
			Policy:        policy.EffectivePolicy{SandboxMode: policy.SandboxWorkspaceWrite},
			ExtraTools:    []agent.Tool{codingtools.NewUpdatePlanTool()},
			SandboxRunner: fakeSandbox,
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		defer cand.Cleanup()
		names := toolNames(cand.Tools)
		count := 0
		for _, name := range names {
			if name == UpdatePlanToolName {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("update_plan count with ExtraTools = %d in %v, want 1", count, names)
		}
	})
}
