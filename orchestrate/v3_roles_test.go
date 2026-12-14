package orchestrate

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
)

type v3FakeMCPTool struct {
	name     string
	readOnly bool
}

func (t v3FakeMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        t.name,
		Description: "fake mcp tool",
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (t v3FakeMCPTool) IsReadOnly() bool { return t.readOnly }

func (t v3FakeMCPTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: "mcp:" + t.name}}, nil
}

func TestV3RolesWorkerInheritsWorkspaceWriteNetworkAndToolCeiling(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	extraDir := t.TempDir()
	canonExtra, err := filepath.EvalSymlinks(extraDir)
	if err != nil {
		t.Fatal(err)
	}
	journalDir := t.TempDir()

	var capturedPolicy codingtools.NormalizedSandboxPolicy
	mgr := NewTreeManager(TreeConfig{
		WorkDir:             canonWork,
		StateDir:            journalDir,
		SessionDB:           filepath.Join(t.TempDir(), "session.sqlite"),
		JournalDir:          journalDir,
		ParentMode:          "workspace-write",
		ParentSandboxMode:   "workspace-write",
		ParentNetworkAccess: true,
		ParentReadableRoots: []string{canonExtra},
		EnableV3Roles:       true,
		MCPTools: []agent.Tool{
			v3FakeMCPTool{name: "ro_mcp", readOnly: true},
			v3FakeMCPTool{name: "rw_mcp", readOnly: false},
		},
		SandboxRunnerFactory: func(policy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			capturedPolicy = policy
			return &fakeChildSandboxRunner{}, nil
		},
	})

	// 1. Spawn tool exposes v3 schema with explorer/worker.
	spawn := mgr.spawnTool(callerScope{}, mgr.config().effectiveSchemaVersion())
	if ver := spawn.(durablesession.ToolVersion).DurableToolVersion(); ver != "3/tree/spawn_subagent" {
		t.Fatalf("v3 version = %q, want 3/tree/spawn_subagent", ver)
	}
	if !strings.Contains(string(spawn.Spec().Parameters), `"explorer"`) || !strings.Contains(string(spawn.Spec().Parameters), `"worker"`) {
		t.Fatalf("v3 schema missing explorer/worker: %s", spawn.Spec().Parameters)
	}

	// 2. explorer gets read-only + search + trusted read-only MCP only.
	cfg := mgr.config()
	expTools, expCloser, err := mgr.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "exp-1",
		Depth:   1,
		Mode:    "explorer",
		WorkDir: canonWork,
	}, cfg)
	if err != nil {
		t.Fatalf("buildChildTools explorer: %v", err)
	}
	if expCloser != nil {
		defer expCloser()
	}
	var expNames []string
	for _, tl := range expTools {
		expNames = append(expNames, tl.Spec().Name)
	}
	for _, want := range []string{"read", "grep", "find", "ls", "ro_mcp"} {
		if !slices.Contains(expNames, want) {
			t.Fatalf("explorer missing %q: %v", want, expNames)
		}
	}
	for _, forbid := range []string{"write", "edit", "bash", "rw_mcp"} {
		if slices.Contains(expNames, forbid) {
			t.Fatalf("explorer must not expose %q: %v", forbid, expNames)
		}
	}

	// 3. worker under workspace-write inherits networkAccess=true, readableRoots, and OptionalDenyWrite.
	workerTools, workerCloser, err := mgr.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "wrk-1",
		Depth:   1,
		Mode:    "worker",
		WorkDir: canonWork,
	}, cfg)
	if err != nil {
		t.Fatalf("buildChildTools worker: %v", err)
	}
	if workerCloser != nil {
		defer workerCloser()
	}
	if !capturedPolicy.AllowNetwork {
		t.Fatalf("worker did not inherit ParentNetworkAccess=true")
	}
	if !slices.Contains(capturedPolicy.ReadableRoots, canonExtra) {
		t.Fatalf("worker did not inherit ReadableRoots %q: %v", canonExtra, capturedPolicy.ReadableRoots)
	}
	if len(capturedPolicy.OptionalDenyWrite) != 3 {
		t.Fatalf("worker should use WorkspaceWriteSandboxPolicy OptionalDenyWrite, got %v", capturedPolicy.OptionalDenyWrite)
	}
	var workerNames []string
	for _, tl := range workerTools {
		workerNames = append(workerNames, tl.Spec().Name)
	}
	for _, want := range []string{"read", "bash", "edit", "write", "grep", "find", "ls", "ro_mcp", "rw_mcp"} {
		if !slices.Contains(workerNames, want) {
			t.Fatalf("worker missing %q: %v", want, workerNames)
		}
	}

	// 4. Parent tool filter ceiling: if parent excluded bash, worker must NOT regain bash!
	mgr.UpdateRuntimePolicy(TreeRuntimePolicy{
		ParentMode:          "workspace-write",
		ParentSandboxMode:   "workspace-write",
		ParentNetworkAccess: true,
		ParentAllowedTools:  []string{"read", "write", "edit", "grep"},
		EnableV3Roles:       true,
		SchemaVersion:       3,
	})
	filteredTools, filteredCloser, err := mgr.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "wrk-nobash",
		Depth:   1,
		Mode:    "worker",
		WorkDir: canonWork,
	}, mgr.config())
	if err != nil {
		t.Fatalf("buildChildTools filtered worker: %v", err)
	}
	if filteredCloser != nil {
		defer filteredCloser()
	}
	for _, tl := range filteredTools {
		if tl.Spec().Name == "bash" {
			t.Fatalf("worker regained excluded bash tool!")
		}
	}

	// 5. read-only parent cannot spawn worker!
	mgr.UpdateRuntimePolicy(TreeRuntimePolicy{
		ParentMode:        "read-only",
		ParentSandboxMode: "read-only",
		EnableV3Roles:     true,
		SchemaVersion:     3,
	})
	if err := checkSubagentModeAllowedWithConfig("read-only", mgr.config(), "worker", true, true); err == nil {
		t.Fatal("read-only parent must not be allowed to spawn worker")
	}

	// 6. danger-full-access parent with unified 7 built-ins: explorer keeps grep/find/ls;
	//    legacy host subagent never gets bash.
	mgr.UpdateRuntimePolicy(TreeRuntimePolicy{
		ParentMode:         "danger-full-access",
		ParentSandboxMode:  "danger-full-access",
		ParentAllowedTools: []string{"read", "bash", "edit", "write", "grep", "find", "ls"},
		EnableV3Roles:      true,
		SchemaVersion:      3,
	})
	dfaExplorerTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "exp-dfa",
		Depth:   1,
		Mode:    "explorer",
		WorkDir: canonWork,
	}, mgr.config())
	if err != nil {
		t.Fatalf("buildChildTools dfa explorer: %v", err)
	}
	var dfaExpNames []string
	for _, tl := range dfaExplorerTools {
		dfaExpNames = append(dfaExpNames, tl.Spec().Name)
	}
	for _, want := range []string{"read", "grep", "find", "ls"} {
		if !slices.Contains(dfaExpNames, want) {
			t.Fatalf("danger-full-access explorer missing %q: %v", want, dfaExpNames)
		}
	}
	hostChildTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "host-nobash",
		Depth:   1,
		Mode:    "host",
		WorkDir: canonWork,
	}, mgr.config())
	if err != nil {
		t.Fatalf("buildChildTools host: %v", err)
	}
	for _, tl := range hostChildTools {
		if tl.Spec().Name == "bash" {
			t.Fatalf("host subagent must not expose bash")
		}
	}
}

func TestV3WorkerDangerFullAccessHostBashReplayUnsafeAndRootLease(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dirA := filepath.Join(canonWork, "dirA")
	dirB := filepath.Join(canonWork, "dirB")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")

	// Verify danger-full-access worker receives real host bash with ReplayUnsafe and destructive guard.
	mgrInspect := NewTreeManager(TreeConfig{
		WorkDir:           canonWork,
		StateDir:          t.TempDir(),
		ParentMode:        "danger-full-access",
		ParentSandboxMode: "danger-full-access",
		EnableV3Roles:     true,
	})
	tools, closer, err := mgrInspect.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "dfa-1",
		Depth:   1,
		Mode:    "worker",
		WorkDir: dirA,
	}, mgrInspect.config())
	if err != nil {
		t.Fatalf("buildChildTools danger-full-access worker: %v", err)
	}
	if closer != nil {
		defer closer()
	}
	var bashTool agent.Tool
	for _, tl := range tools {
		if tl.Spec().Name == "bash" {
			bashTool = tl
		}
	}
	if bashTool == nil {
		t.Fatal("danger-full-access worker must receive host bash tool")
	}
	if rs, ok := bashTool.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
		t.Fatal("danger-full-access worker bash must remain ReplayUnsafe")
	}
	if rp, ok := bashTool.(durable.ToolReplayPolicy); ok && rp.ReplayPolicy() != durable.ReplayUnsafe {
		t.Fatalf("danger-full-access worker bash ReplayPolicy = %v, want ReplayUnsafe", rp.ReplayPolicy())
	}
	// Real host bash succeeds for harmless command.
	out, err := bashTool.Execute(ctx, json.RawMessage(`{"command":"pwd"}`), nil)
	if err != nil || len(out) == 0 || !strings.Contains(out[0].Text, "dirA") {
		t.Fatalf("worker host bash pwd failed: out=%+v err=%v", out, err)
	}
	// Built-in destructive bash guard blocks `rm -rf /`.
	if _, err := bashTool.Execute(ctx, json.RawMessage(`{"command":"rm -rf /"}`), nil); err == nil || !strings.Contains(err.Error(), "destructive bash command blocked") {
		t.Fatalf("worker host bash must block `rm -rf /`, got err=%v", err)
	}

	// Verify ROOT WriteLease on BOTH spawn and send:
	// Worker 1 in dirA holds root lease -> spawning Worker 2 in sibling dirB MUST fail with conflict!
	// After Worker 1 finishes -> spawning Worker 2 in dirB succeeds -> send to Worker 1 while Worker 2 is active MUST fail with conflict!
	w1Started := make(chan struct{})
	w1Release := make(chan struct{})
	w2Started := make(chan struct{})
	w2Release := make(chan struct{})
	var w1Once, w2Once sync.Once
	var rootStep atomic.Int32
	var toolErrors []string
	var errMu sync.Mutex

	prov := providerFunc(func(callCtx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(callCtx)
		switch id.AgentID {
		case "w1":
			w1Once.Do(func() { close(w1Started) })
			<-w1Release
			return stopTextReply("w1 ok"), nil
		case "w2":
			w2Once.Do(func() { close(w2Started) })
			<-w2Release
			return stopTextReply("w2 ok"), nil
		}
		for _, m := range req.Messages {
			if m.Role == "tool" {
				for _, b := range m.Content {
					if strings.Contains(b.Text, "lease") || strings.Contains(b.Text, "conflict") {
						errMu.Lock()
						toolErrors = append(toolErrors, b.Text)
						errMu.Unlock()
					}
				}
			}
		}
		switch rootStep.Add(1) {
		case 1:
			// Spawn w1 in dirA (non-blocking).
			return toolCallReply(makeToolBlock("s1", "spawn_subagent", `{"id":"w1","role":"worker","work_dir":"dirA","prompt":"work A","wait":false}`)), nil
		case 2:
			<-w1Started
			// Attempt to spawn w2 in sibling dirB while w1 holds root lease -> MUST fail!
			return toolCallReply(makeToolBlock("s2", "spawn_subagent", `{"id":"w2","role":"worker","work_dir":"dirB","prompt":"work B","wait":false}`)), nil
		case 3:
			// Release w1 and wait for it to finish.
			close(w1Release)
			return toolCallReply(makeToolBlock("wt1", "wait_subagents", `{"ids":["w1"]}`)), nil
		case 4:
			// Now spawn w2 in dirB -> MUST succeed!
			return toolCallReply(makeToolBlock("s3", "spawn_subagent", `{"id":"w2","role":"worker","work_dir":"dirB","prompt":"work B","wait":false}`)), nil
		case 5:
			<-w2Started
			// Attempt to send follow-up to w1 (dirA) while w2 (dirB) holds root lease -> MUST fail!
			return toolCallReply(makeToolBlock("snd1", "send_subagent", `{"id":"w1","prompt":"more A","wait":false}`)), nil
		case 6:
			close(w2Release)
			return toolCallReply(makeToolBlock("wt2", "wait_subagents", `{"ids":["w2"]}`)), nil
		default:
			return stopTextReply("all done"), nil
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentMode:        "danger-full-access",
		ParentSandboxMode: "danger-full-access",
		EnableV3Roles:     true,
	})
	rootSess, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    mgr.Tools(),
		Controls: sdk.NewControls(false),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatalf("OpenWithOptions: %v", err)
	}
	defer rootSess.Close()

	if err := rootSess.Prompt(ctx, "test root lease across sibling subdirs"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	errMu.Lock()
	errsCopy := slices.Clone(toolErrors)
	errMu.Unlock()
	// Expect at least 2 lease conflicts: once on spawn(w2) while w1 held root lease,
	// and once on send(w1) while w2 held root lease!
	if len(errsCopy) < 2 {
		t.Fatalf("expected >= 2 root write lease conflict errors (spawn + send across sibling subdirs), got %d: %v", len(errsCopy), errsCopy)
	}
}

type v3NamedMCPTool struct {
	server   string
	remote   string
	readOnly bool
}

func (f v3NamedMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:       f.server + "__" + f.remote,
		Parameters: json.RawMessage(`{"type":"object"}`),
	}
}

func (f v3NamedMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: f.server + "/" + f.remote}}, nil
}

func (f v3NamedMCPTool) IsReadOnly() bool   { return f.readOnly }
func (f v3NamedMCPTool) RemoteName() string { return f.remote }
func (f v3NamedMCPTool) ServerName() string { return f.server }

func TestChildSubagentsApplyDeferredMCPProxy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}

	var largeMCP []agent.Tool
	for i := 1; i <= 10; i++ {
		largeMCP = append(largeMCP, v3NamedMCPTool{
			server:   "mega",
			remote:   fmt.Sprintf("op_%02d", i),
			readOnly: i <= 2,
		})
	}

	prov := providerFunc(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		return stopTextReply("done"), nil
	})
	parentTools := mcpclient.ApplyDeferredProxy(largeMCP, false, mcpclient.DeferredOptions{})
	parentSystem := mcpclient.WithDeferredCatalog("Keep this instruction.", parentTools)
	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "test-model",
		System:            parentSystem,
		WorkDir:           canonWork,
		StateDir:          t.TempDir(),
		SessionDB:         filepath.Join(t.TempDir(), "session.sqlite"),
		ParentMode:        "workspace-write",
		ParentSandboxMode: "workspace-write",
		EnableV3Roles:     true,
		MCPTools:          largeMCP,
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &fakeChildSandboxRunner{}, nil
		},
	})
	cfg := mgr.config()

	// 1. explorer receives read-only deferred proxy exposing ONLY the 2 read-only tools.
	root, err := durablesession.OpenWithOptions(t.Context(), cfg.SessionDB, sdk.Config{
		Provider: prov, Model: "test-model", CWD: canonWork,
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	explorer := SubagentRecord{ID: "exp-defer", Depth: 1, Mode: "explorer", WorkDir: canonWork}
	if err := root.Transaction(t.Context(), func(tx *durable.Tx) error {
		return writeTreeStateTx(tx, SubagentTreeState{Agents: map[string]SubagentRecord{explorer.ID: explorer}})
	}); err != nil {
		t.Fatal(err)
	}
	child, err := mgr.resolveChild(t.Context(), root, explorer.ID)
	if err != nil {
		t.Fatalf("resolveChild explorer: %v", err)
	}
	if child.Close != nil {
		defer child.Close()
	}
	childPrompt := child.Config.System
	if strings.Contains(childPrompt, "op_05") || !strings.Contains(childPrompt, "op_01, op_02") ||
		!strings.Contains(childPrompt, "Keep this instruction.") || strings.Count(childPrompt, "<deferred_mcp_tools>") != 1 {
		t.Fatalf("explorer inherited the wrong deferred catalog:\n%s", childPrompt)
	}
	expTools := child.Config.Tools
	var expCall agent.Tool
	for _, tl := range expTools {
		if tl.Spec().Name == "mega__op_01" {
			t.Fatal("explorer should fold large MCP server into deferred proxy")
		}
		if tl.Spec().Name == mcpclient.DeferredToolCallName {
			expCall = tl
		}
	}
	if expCall == nil {
		t.Fatal("explorer missing mcp_tool_call")
	}
	if !expCall.(mcpclient.ReadOnlyTool).IsReadOnly() {
		t.Fatal("explorer mcp_tool_call must be read-only")
	}
	if _, err := expCall.Execute(t.Context(), json.RawMessage(`{"server":"mega","tool":"op_05"}`), nil); err == nil {
		t.Fatal("explorer mcp_tool_call allowed writable deferred tool")
	}
	if block := mcpclient.FormatDeferredCatalogBlock(expTools); strings.Contains(block, "op_05") || !strings.Contains(block, "op_01") {
		t.Fatalf("explorer deferred catalog leaked writable tools or missed read-only tool:\n%s", block)
	}

	// 2. worker receives writable deferred proxy exposing all 10 tools.
	wrkTools, wrkCloser, err := mgr.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "wrk-defer",
		Depth:   1,
		Mode:    "worker",
		WorkDir: canonWork,
	}, cfg)
	if err != nil {
		t.Fatalf("buildChildTools worker: %v", err)
	}
	if wrkCloser != nil {
		defer wrkCloser()
	}
	var wrkCall agent.Tool
	for _, tl := range wrkTools {
		if tl.Spec().Name == mcpclient.DeferredToolCallName {
			wrkCall = tl
		}
	}
	if wrkCall == nil {
		t.Fatal("worker missing mcp_tool_call")
	}
	if wrkCall.(mcpclient.ReadOnlyTool).IsReadOnly() {
		t.Fatal("worker mcp_tool_call must not be read-only")
	}
	if blocks, err := wrkCall.Execute(t.Context(), json.RawMessage(`{"server":"mega","tool":"op_05"}`), nil); err != nil || blocks[0].Text != "mega/op_05" {
		t.Fatalf("worker mcp_tool_call failed on writable tool: blocks=%+v err=%v", blocks, err)
	}

	// 3. explorer with a large server that has 0 read-only tools omits BOTH meta-tools.
	var rwOnly []agent.Tool
	for i := 1; i <= 10; i++ {
		rwOnly = append(rwOnly, v3NamedMCPTool{server: "mut", remote: fmt.Sprintf("w_%02d", i), readOnly: false})
	}
	cfgRWOnly := cfg
	cfgRWOnly.MCPTools = rwOnly
	expNoneTools, expNoneCloser, err := mgr.buildChildToolsWithCloser(t.Context(), nil, SubagentRecord{
		ID:      "exp-none",
		Depth:   1,
		Mode:    "explorer",
		WorkDir: canonWork,
	}, cfgRWOnly)
	if err != nil {
		t.Fatalf("buildChildTools explorer (0 RO): %v", err)
	}
	if expNoneCloser != nil {
		defer expNoneCloser()
	}
	for _, tl := range expNoneTools {
		if tl.Spec().Name == mcpclient.DeferredToolSearchName || tl.Spec().Name == mcpclient.DeferredToolCallName {
			t.Fatalf("explorer with 0 RO deferred tools leaked meta-tool %q", tl.Spec().Name)
		}
	}
}

func TestExplorerUsesReadOnlySandboxPolicyWideReadAndDenyBlacklist(t *testing.T) {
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

	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	canonOutside, err := filepath.EvalSymlinks(outside)
	if err != nil {
		t.Fatal(err)
	}
	sessionDB := filepath.Join(canonOutside, "root-session.sqlite")
	extFile := filepath.Join(canonOutside, "public.txt")
	homeFile := filepath.Join(canonHome, "notes.txt")
	modelsFile := filepath.Join(duraHome, "models.json")
	for p, content := range map[string]string{
		sessionDB:  "SESSION_DB_SECRET\n",
		extFile:    "EXPLORER_OUTSIDE_OK\n",
		homeFile:   "EXPLORER_HOME_OK\n",
		modelsFile: "EXPLORER_MODELS_SECRET\n",
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	linkToModels := filepath.Join(canonWork, "link_models")
	if err := os.Symlink(modelsFile, linkToModels); err != nil {
		t.Fatal(err)
	}

	mgr := NewTreeManager(TreeConfig{
		WorkDir:           canonWork,
		StateDir:          t.TempDir(),
		SessionDB:         sessionDB,
		ParentMode:        "workspace-write",
		ParentSandboxMode: "workspace-write",
		EnableV3Roles:     true,
	})
	expTools, err := buildTestChildTools(t, mgr, ctx, nil, SubagentRecord{
		ID:      "exp-wide",
		Depth:   1,
		Mode:    "explorer",
		WorkDir: canonWork,
	}, mgr.config())
	if err != nil {
		t.Fatalf("buildTestChildTools explorer: %v", err)
	}
	byName := make(map[string]agent.Tool, len(expTools))
	for _, tl := range expTools {
		byName[tl.Spec().Name] = tl
	}

	// Explorer can read/grep/find/ls non-sensitive external files (absolute and ~/).
	for _, tc := range []struct {
		path string
		want string
	}{
		{extFile, "EXPLORER_OUTSIDE_OK"},
		{"~/notes.txt", "EXPLORER_HOME_OK"},
	} {
		raw, _ := json.Marshal(map[string]string{"path": tc.path})
		out, err := byName["read"].Execute(ctx, raw, nil)
		if err != nil || len(out) == 0 || !strings.Contains(out[0].Text, tc.want) {
			t.Fatalf("explorer read(%q) = (%+v, %v), want %q", tc.path, out, err, tc.want)
		}
	}
	grepArgs, _ := json.Marshal(map[string]string{"pattern": "EXPLORER_", "path": canonOutside})
	grepOut, err := byName["grep"].Execute(ctx, grepArgs, nil)
	if err != nil || len(grepOut) == 0 || !strings.Contains(grepOut[0].Text, "EXPLORER_OUTSIDE_OK") {
		t.Fatalf("explorer grep outside = (%+v, %v)", grepOut, err)
	}
	if strings.Contains(grepOut[0].Text, "SESSION_DB_SECRET") {
		t.Fatalf("explorer grep leaked parent session DB:\n%s", grepOut[0].Text)
	}

	// Explorer rejects blacklisted paths, parent session DB, and symlinks to blacklisted files.
	for _, denied := range []string{modelsFile, "~/.dura/models.json", sessionDB, linkToModels} {
		raw, _ := json.Marshal(map[string]string{"path": denied})
		if _, err := byName["read"].Execute(ctx, raw, nil); err == nil {
			t.Errorf("explorer read(%q) unexpectedly succeeded", denied)
		}
	}
}
