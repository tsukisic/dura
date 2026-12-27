package daemon_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/transcript"
	_ "modernc.org/sqlite"
)

type failingCatalogFactory struct {
	buildErr error
}

func (f *failingCatalogFactory) OpenSession(_ context.Context, _ daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	return nil, errors.New("OpenSession must not be called when BuildToolCatalog fails")
}

func (f *failingCatalogFactory) BuildToolCatalog(_ context.Context, _ daemon.SessionOpenParams) ([]agent.Tool, func() error, error) {
	return nil, nil, f.buildErr
}

func TestRecoveryPrecheckEmptyCandidatesNeedsAttention(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. Direct unit check: RequireFingerprintCheck + empty candidates -> Safe:false (tool_catalog_unavailable).
	verdict := daemon.CheckRecoverySafety(ctx, daemon.SafetyCheckInput{
		Raw: durable.RawInspection{
			Exists: true,
			LiveTasks: []durable.Task{
				{ID: 1, Kind: "dura.conversation.generate", Status: durable.Running},
			},
		},
		RequireFingerprintCheck: true,
		CandidateBuildErrors:    []error{errors.New("sandbox binary missing")},
	})
	if verdict.Safe || verdict.Reason != "tool_catalog_unavailable" || !strings.Contains(verdict.Details, "sandbox binary missing") {
		t.Fatalf("unexpected verdict: %+v", verdict)
	}

	// 2. Full Supervisor E2E: crashed live session where BuildToolCatalog fails MUST enter needs_attention!
	liveDB := filepath.Join(root, "live-empty-cand.sqlite")
	seedLiveSessionWithHostTools(t, workDir, liveDB)

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: &failingCatalogFactory{buildErr: errors.New("OS sandbox unavailable")},
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Store().UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:      "s-empty-cand",
		SessionDB:      liveDB,
		CWD:            workDir,
		Source:         "acp",
		State:          daemon.RunStateActive,
		Model:          "test-model",
		ActiveExecMode: "workspace-write",
	}); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "s-empty-cand enters needs_attention", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-empty-cand")
		return ok && r.State == daemon.RunStateNeedsAttention
	})

	run, _, _ := d.Store().GetSupervisedRun(ctx, "s-empty-cand")
	if run.Reason != "tool_catalog_unavailable" || !strings.Contains(run.LastError, "OS sandbox unavailable") {
		t.Fatalf("run = (%s, %s, %q), want (needs_attention, tool_catalog_unavailable, OS sandbox unavailable)", run.State, run.Reason, run.LastError)
	}
}

func startMockMixedMCPServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-ro-test")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"mixed-mcp","version":"1.0"},"instructions":"MIXED_MCP_INSTRUCTIONS_MARKER"}}`, req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"tools":[
				{"name":"ro_lookup","description":"Read-only lookup","inputSchema":{"type":"object","properties":{}},"annotations":{"readOnlyHint":true,"destructiveHint":false}},
				{"name":"rw_mutate","description":"Mutating action","inputSchema":{"type":"object","properties":{}},"annotations":{"readOnlyHint":false,"destructiveHint":true}}
			]}}`, req.ID)
		default:
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{}}`, req.ID)
		}
	}))
}

func TestDaemonReadOnlyFiltersNonReadOnlyMCPTools(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	mcpSrv := startMockMixedMCPServer(t)
	defer mcpSrv.Close()

	// Configure user-level trusted MCP server with BOTH read-only and mutating tools.
	settingsBytes, _ := json.Marshal(map[string]any{
		"sandboxMode": "read-only",
		"mcpServers": map[string]any{
			"mixed": map[string]any{
				"url":     mcpSrv.URL,
				"trusted": true,
			},
		},
	})
	if err := os.WriteFile(filepath.Join(homeDir, "settings.json"), settingsBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	var seenOpenTools []string
	prov := &ctxScriptedProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		for _, tl := range req.Tools {
			seenOpenTools = append(seenOpenTools, tl.Name)
		}
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:   homeDir,
		Provider:  prov,
		Model:     "test-model",
		AutoRetry: false,
	})

	// 1. BuildToolCatalog in read-only mode MUST include ro_lookup and EXCLUDE rw_mutate.
	catTools, closer, err := factory.BuildToolCatalog(ctx, daemon.SessionOpenParams{
		SessionID: "ro-cat",
		CWD:       workDir,
		Source:    "acp",
		ExecMode:  "read-only",
	})
	if err != nil {
		t.Fatalf("BuildToolCatalog: %v", err)
	}
	defer closer()
	var catNames []string
	for _, tl := range catTools {
		catNames = append(catNames, tl.Spec().Name)
	}
	if !slices.Contains(catNames, "mixed__ro_lookup") {
		t.Fatalf("BuildToolCatalog(read-only) missing trusted read-only MCP tool mixed__ro_lookup: %v", catNames)
	}
	if slices.Contains(catNames, "mixed__rw_mutate") || slices.Contains(catNames, "rw_mutate") {
		t.Fatalf("BuildToolCatalog(read-only) leaked mutating MCP tool: %v", catNames)
	}

	// 2. OpenSession in read-only mode (including host-injected MCP) MUST include ro_lookup and EXCLUDE rw_mutate.
	sess, err := factory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "ro-live",
		SessionDB: filepath.Join(root, "ro-live.sqlite"),
		CWD:       workDir,
		Source:    "acp",
		ExecMode:  "read-only",
		MCPServers: []acp.MCPServerConfig{{
			Type: "http",
			Name: "host_mixed",
			URL:  mcpSrv.URL,
		}},
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()
	if err := sess.PromptMessageWithKey(ctx, "t1", agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: "check tools"}},
	}); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if !slices.Contains(seenOpenTools, "mixed__ro_lookup") {
		t.Fatalf("OpenSession(readonly) missing mixed__ro_lookup: %v", seenOpenTools)
	}
	if slices.Contains(seenOpenTools, "mixed__rw_mutate") || slices.Contains(seenOpenTools, "host_mixed__rw_mutate") || slices.Contains(seenOpenTools, "rw_mutate") {
		t.Fatalf("OpenSession(readonly) leaked mutating MCP tool: %v", seenOpenTools)
	}
}

func TestDaemonACPAdditionalDirectoriesAndPeerCompatibility(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")

	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	extraDir := filepath.Join(root, "extra-docs")
	otherDir := filepath.Join(root, "other-docs")
	for _, dir := range []string{homeDir, workDir, extraDir, otherDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	extraFile := filepath.Join(extraDir, "guide.txt")
	if err := os.WriteFile(extraFile, []byte("EXTRA_DOC_BODY\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var step atomic.Int32
	var readText string
	prov := &ctxScriptedProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		for _, m := range req.Messages {
			if m.Role == "tool" {
				for _, b := range m.Content {
					if strings.Contains(b.Text, "EXTRA_DOC_BODY") {
						readText = b.Text
					}
				}
			}
		}
		switch step.Add(1) {
		case 1:
			args1, _ := json.Marshal(map[string]any{"path": extraFile})
			return agent.Reply{
				Content: []agent.Block{
					{Type: "tool_call", ID: "c1", Name: "read", Arguments: args1},
				},
				StopReason: "tool_use",
			}, nil
		case 2:
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "read ok"}}, StopReason: "stop"}, nil
		case 3:
			args2, _ := json.Marshal(map[string]any{"path": extraFile, "content": "hack"})
			return agent.Reply{
				Content: []agent.Block{
					{Type: "tool_call", ID: "c2", Name: "edit", Arguments: args2},
				},
				StopReason: "tool_use",
			}, nil
		default:
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "checked"}}, StopReason: "stop"}, nil
		}
	}}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:   homeDir,
		Provider:  prov,
		Model:     "test-model",
		AutoRetry: false,
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        homeDir,
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: factory,
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()

	c1 := dialACPClient(t, d.ACPSocketPath())
	defer c1.close()
	_ = c1.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := c1.call("session/new", map[string]any{
		"cwd":                   workDir,
		"additionalDirectories": []string{extraDir, extraDir}, // duplicate to test deduplication
	})
	resObj := newRes["result"].(map[string]any)
	sid := resObj["sessionId"].(string)

	// Verify ACP advertises the 3 standard modes and defaults to workspace-write!
	modesObj := resObj["modes"].(map[string]any)
	if modesObj["currentModeId"] != "workspace-write" {
		t.Fatalf("currentModeId = %v, want workspace-write", modesObj["currentModeId"])
	}

	// Verify persisted versioned policy snapshot in daemon.db includes canonicalized readableRoots.
	run, ok, _ := d.Store().GetSupervisedRun(ctx, sid)
	if !ok || run.PolicySnapshotVersion != policy.PolicySnapshotVersion || run.ActivePolicyJSON == "" {
		t.Fatalf("expected persisted versioned policy snapshot, got ver=%d json=%q", run.PolicySnapshotVersion, run.ActivePolicyJSON)
	}
	snapPol, err := policy.UnmarshalSnapshot(run.ActivePolicyJSON)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot: %v", err)
	}
	canonExtra, _ := filepath.EvalSymlinks(extraDir)
	if len(snapPol.ReadableRoots) != 1 || snapPol.ReadableRoots[0] != canonExtra {
		t.Fatalf("persisted ReadableRoots = %v, want [%s]", snapPol.ReadableRoots, canonExtra)
	}

	// Turn 1: reading extraFile from additionalDirectory MUST succeed!
	pRes := c1.call("session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": "read extra"}},
	})
	if pRes["error"] != nil {
		t.Fatalf("read prompt error: %v", pRes["error"])
	}
	if !strings.Contains(readText, "EXTRA_DOC_BODY") {
		t.Fatalf("expected read from additionalDirectory to succeed, got %q", readText)
	}

	// Turn 2: writing to extraFile inside additionalDirectory MUST fail closed and leave file untouched!
	pRes2 := c1.call("session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": "write extra"}},
	})
	if pRes2["error"] != nil {
		t.Fatalf("write admission error should reach the model as a tool result: %+v", pRes2)
	}
	entries, err := durablesession.ReadTranscript(ctx, run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(entries, func(entry transcript.Entry) bool {
		return entry.Message != nil && entry.Message.ToolCallID == "c2" && entry.Message.IsError
	}) {
		t.Fatal("write to additionalDirectory did not record a failed tool result")
	}
	afterBytes, _ := os.ReadFile(extraFile)
	if string(afterBytes) != "EXTRA_DOC_BODY\n" {
		t.Fatalf("extraFile was mutated: %q", afterBytes)
	}

	// Peer connection with matching additionalDirectories attaches cleanly.
	c2 := dialACPClient(t, d.ACPSocketPath())
	defer c2.close()
	_ = c2.call("initialize", map[string]any{"protocolVersion": 1})
	loadOK := c2.call("session/load", map[string]any{
		"sessionId":             sid,
		"cwd":                   workDir,
		"additionalDirectories": []string{extraDir},
	})
	if loadOK["error"] != nil {
		t.Fatalf("peer attach with matching additionalDirectories failed: %v", loadOK["error"])
	}

	// Peer connection with incompatible additionalDirectories is rejected!
	c3 := dialACPClient(t, d.ACPSocketPath())
	defer c3.close()
	_ = c3.call("initialize", map[string]any{"protocolVersion": 1})
	loadBad := c3.call("session/load", map[string]any{
		"sessionId":             sid,
		"cwd":                   workDir,
		"additionalDirectories": []string{otherDir},
	})
	if loadBad["error"] == nil {
		t.Fatalf("expected incompatible additionalDirectories attach to fail, got %+v", loadBad)
	}
}

func TestDaemonUnifiedUserSettingsAndQueueIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")

	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	mcpSrv := startMockMixedMCPServer(t)
	defer mcpSrv.Close()

	// Write ~/.dura/settings.json + ~/.dura/AGENTS.md.
	userSettings, _ := json.Marshal(map[string]any{
		"sandboxMode":   "workspace-write",
		"networkAccess": true,
		"agents":        map[string]any{"enabled": true},
		"mcpServers": map[string]any{
			"user_mcp": map[string]any{"url": mcpSrv.URL, "trusted": true},
		},
	})
	if err := os.WriteFile(filepath.Join(homeDir, "settings.json"), userSettings, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, "AGENTS.md"), []byte("USER_GLOBAL_AGENTS_MARKER"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Trusted project tries to escalate to danger-full-access and defines a project hook.
	if err := os.MkdirAll(filepath.Join(workDir, ".dura"), 0o700); err != nil {
		t.Fatal(err)
	}
	projSettings, _ := json.Marshal(map[string]any{
		"sandboxMode": "danger-full-access",
		"mcpServers": map[string]any{
			"proj_mcp": map[string]any{"url": mcpSrv.URL, "trusted": true},
		},
	})
	if err := os.WriteFile(filepath.Join(workDir, ".dura", "settings.json"), projSettings, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := resources.SetTrust(workDir, homeDir, true); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var capturedPolicies []codingtools.NormalizedSandboxPolicy
	var capturedSystem string
	var capturedTools []string

	prov := &ctxScriptedProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		mu.Lock()
		capturedSystem = req.System
		capturedTools = nil
		for _, tl := range req.Tools {
			capturedTools = append(capturedTools, tl.Name)
		}
		mu.Unlock()
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:   homeDir,
		Provider:  prov,
		Model:     "test-model",
		AutoRetry: false,
		SandboxRunnerFactory: func(p codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			mu.Lock()
			capturedPolicies = append(capturedPolicies, p)
			mu.Unlock()
			return codingtools.NewOSSandboxRunner(p)
		},
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        homeDir,
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: factory,
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// 1. ACP session loads user settings (workspace-write, networkAccess=true, agents.enabled=true, user MCP, AGENTS.md)
	//    and refuses project escalation to danger-full-access!
	c := dialACPClient(t, d.ACPSocketPath())
	defer c.close()
	_ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := c.call("session/new", map[string]any{"cwd": workDir})
	sid := newRes["result"].(map[string]any)["sessionId"].(string)
	pRes := c.call("session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": "hello"}},
	})
	if pRes["error"] != nil {
		t.Fatalf("prompt error: %v", pRes["error"])
	}

	mu.Lock()
	acpPol := capturedPolicies[len(capturedPolicies)-1]
	sysPrompt := capturedSystem
	acpTools := slices.Clone(capturedTools)
	mu.Unlock()

	if !acpPol.AllowNetwork {
		t.Fatal("expected ACP session to inherit networkAccess=true from ~/.dura/settings.json")
	}
	if !strings.Contains(sysPrompt, "running inside Dura") || !strings.Contains(sysPrompt, "Batch code searches") {
		t.Fatalf("expected durad ACP session to include Dura harness prompt, got system=%q", sysPrompt)
	}
	if !strings.Contains(sysPrompt, "USER_GLOBAL_AGENTS_MARKER") {
		t.Fatalf("expected durad ACP session to load ~/.dura/AGENTS.md, got system=%q", sysPrompt)
	}
	if !strings.Contains(sysPrompt, "<mcp_instructions>") || !strings.Contains(sysPrompt, "MIXED_MCP_INSTRUCTIONS_MARKER") {
		t.Fatalf("expected durad ACP session to append <mcp_instructions>, got system=%q", sysPrompt)
	}
	if !slices.Contains(acpTools, "spawn_subagent") {
		t.Fatalf("expected agents.enabled=true to expose spawn_subagent, got %v", acpTools)
	}
	if !slices.Contains(acpTools, "user_mcp__ro_lookup") {
		t.Fatalf("expected user_mcp tool user_mcp__ro_lookup to be loaded, got %v", acpTools)
	}

	// 2. Background queue event MUST default to networkAccess=false (ignoring user interactive networkAccess=true)
	//    and must NOT load project MCP servers!
	if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
		ID:     "ev-net-isolated",
		CWD:    workDir,
		Prompt: "background check",
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, "ev-net-isolated completed", func() bool {
		ev, ok, _ := d.Store().GetQueueEvent(ctx, "ev-net-isolated")
		return ok && ev.Status == daemon.QueueStatusCompleted
	})

	mu.Lock()
	queuePol := capturedPolicies[len(capturedPolicies)-1]
	mu.Unlock()
	if queuePol.AllowNetwork {
		t.Fatal("background queue MUST have AllowNetwork=false even when ~/.dura/settings.json has networkAccess=true")
	}
}

func TestDaemonStoreMigratesLegacySupervisedRunsSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(shortTempDir(t), "legacy-daemon.db")

	// Seed an old daemon.db WITHOUT policy_snapshot_version, active_policy_json, pending_policy_json.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE supervised_runs (
			session_id TEXT PRIMARY KEY,
			session_db TEXT NOT NULL UNIQUE,
			journal_dir TEXT NOT NULL DEFAULT '',
			cwd TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT 'acp',
			state TEXT NOT NULL DEFAULT 'idle',
			reason TEXT NOT NULL DEFAULT '',
			incident_seq INTEGER NOT NULL DEFAULT 0,
			acknowledged_intents_json TEXT NOT NULL DEFAULT '[]',
			model TEXT NOT NULL DEFAULT '',
			thinking_level TEXT NOT NULL DEFAULT '',
			active_exec_mode TEXT NOT NULL DEFAULT 'host',
			active_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			pending_exec_mode TEXT NOT NULL DEFAULT '',
			pending_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			base_turn_key TEXT NOT NULL DEFAULT '',
			active_attempt_key TEXT NOT NULL DEFAULT '',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			next_retry_at TEXT NOT NULL DEFAULT '',
			ephemeral_mcp_bound INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		);
		INSERT INTO supervised_runs (session_id, session_db, cwd, active_exec_mode, created_at, updated_at)
		VALUES ('legacy-1', '/tmp/legacy-1.sqlite', '/tmp', 'host', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	store, err := daemon.OpenStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenStore migration failed: %v", err)
	}
	defer store.Close()

	run, ok, err := store.GetSupervisedRun(ctx, "legacy-1")
	if err != nil || !ok {
		t.Fatalf("GetSupervisedRun legacy-1: ok=%v err=%v", ok, err)
	}
	if run.ActiveExecMode != "host" || run.PolicySnapshotVersion != 0 || run.ActivePolicyJSON != "" {
		t.Fatalf("unexpected migrated legacy row: %+v", run)
	}
}

func TestDaemonStoreRejectsRetiredImageColumns(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), "daemon.db")
	store, err := daemon.OpenStore(t.Context(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, alterErr := db.ExecContext(t.Context(), `ALTER TABLE scheduled_jobs ADD COLUMN sandbox_image TEXT NOT NULL DEFAULT ''`)
	if err := errors.Join(alterErr, db.Close()); err != nil {
		t.Fatal(err)
	}
	store, err = daemon.OpenStore(t.Context(), dbPath)
	if err == nil {
		t.Fatalf("OpenStore accepted a retired schema: %v", store.Close())
	}
	if !strings.Contains(err.Error(), "retired column") {
		t.Fatalf("OpenStore: %v, want retired column error", err)
	}
}

func TestDaemonResolvesModelsJSONFromHomeDir(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	homeDir := t.TempDir()
	workDir := t.TempDir()
	sessionDB := filepath.Join(t.TempDir(), "models-json.sqlite")

	modelsJSON := `{
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": "http://127.0.0.1:1/v1",
      "models": [
        { "id": "test-model", "name": "Test Model", "reasoning": true }
      ]
    }
  }
}`
	if err := os.WriteFile(filepath.Join(homeDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            homeDir,
		DefaultSandboxMode: "read-only",
	})
	sess, err := factory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "models-json-1",
		SessionDB: sessionDB,
		CWD:       workDir,
		Model:     "local/test-model",
	})
	if err != nil {
		t.Fatalf("OpenSession with models.json failed: %v", err)
	}
	defer sess.Close()

	snap := sess.Snapshot()
	if snap.Models == nil || snap.Models.CurrentModelID != "local/test-model" {
		t.Fatalf("expected CurrentModelID local/test-model, got %+v", snap.Models)
	}
	if len(snap.Models.AvailableModels) == 0 {
		t.Fatalf("expected discovered AvailableModels from models.json")
	}
	hasThinking := false
	for _, opt := range snap.ConfigOptions {
		if opt.ID == "thought_level" {
			hasThinking = true
		}
	}
	if !hasThinking {
		t.Fatalf("expected thought_level config option in Snapshot, got %+v", snap.ConfigOptions)
	}
}

func TestDaemonACPExcludesUnconfiguredBuiltinsAndNonChatModels(t *testing.T) {
	ctx := context.Background()
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("DEEPSEEK_API_KEY", "")
	t.Setenv("DURA_MODEL", "")
	t.Setenv("DURA_API", "")
	t.Setenv("DURA_BASE_URL", "")
	t.Setenv("DURA_API_KEY", "")

	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"data":[
			{"id":"chat-a","kind":"chat","native_endpoints":["/v1/responses"]},
			{"id":"embed-a","kind":"embedding","native_endpoints":["/v1/embeddings"]},
			{"id":"rerank-a","native_endpoints":["/v1/rerank"]},
			{"id":"chat-b"}
		]}`)
	}))
	defer gateway.Close()

	homeDir := t.TempDir()
	workDir := t.TempDir()
	modelsJSON := fmt.Sprintf(`{
  "defaultEndpoint": "capgate",
  "endpoints": {
    "capgate": { "baseUrl": %q }
  }
}`, gateway.URL+"/v1")
	if err := os.WriteFile(filepath.Join(homeDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            homeDir,
		DefaultSandboxMode: "read-only",
	})
	sess, err := factory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "acp-filter-1",
		SessionDB: filepath.Join(t.TempDir(), "acp-filter.sqlite"),
		CWD:       workDir,
	})
	if err != nil {
		t.Fatalf("OpenSession failed: %v", err)
	}
	defer sess.Close()

	snap := sess.Snapshot()
	if snap.Models == nil || snap.Models.CurrentModelID != "capgate/chat-a" {
		t.Fatalf("expected CurrentModelID capgate/chat-a, got %+v", snap.Models)
	}
	var availIDs []string
	for _, m := range snap.Models.AvailableModels {
		availIDs = append(availIDs, m.ModelID)
	}
	wantIDs := []string{"capgate/chat-a", "capgate/chat-b"}
	if !slices.Equal(availIDs, wantIDs) {
		t.Fatalf("ACP AvailableModels = %q, want %q", availIDs, wantIDs)
	}

	// Default fallback selection with only a configured provider (no defaultEndpoint)
	// must pick that provider's model rather than an unconfigured builtin.
	providerOnlyHome := t.TempDir()
	providerOnlyJSON := `{
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": "http://127.0.0.1:1/v1",
      "models": [{ "id": "local-chat", "name": "Local Chat" }]
    }
  }
}`
	if err := os.WriteFile(filepath.Join(providerOnlyHome, "models.json"), []byte(providerOnlyJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	providerFactory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            providerOnlyHome,
		DefaultSandboxMode: "read-only",
	})
	provSess, err := providerFactory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "acp-fallback-1",
		SessionDB: filepath.Join(t.TempDir(), "acp-fallback.sqlite"),
		CWD:       workDir,
	})
	if err != nil {
		t.Fatalf("OpenSession with provider-only models.json failed: %v", err)
	}
	defer provSess.Close()

	provSnap := provSess.Snapshot()
	if provSnap.Models == nil || provSnap.Models.CurrentModelID != "local/local-chat" {
		t.Fatalf("expected fallback CurrentModelID local/local-chat, got %+v", provSnap.Models)
	}
	var provAvail []string
	for _, m := range provSnap.Models.AvailableModels {
		provAvail = append(provAvail, m.ModelID)
	}
	if want := []string{"local/local-chat"}; !slices.Equal(provAvail, want) {
		t.Fatalf("provider-only AvailableModels = %q, want %q", provAvail, want)
	}

	// Empty models.json with no env credentials must not fall back to an unconfigured builtin.
	emptyHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(emptyHome, "models.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFactory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            emptyHome,
		DefaultSandboxMode: "read-only",
	})
	if _, err := emptyFactory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "acp-empty-1",
		SessionDB: filepath.Join(t.TempDir(), "acp-empty.sqlite"),
		CWD:       workDir,
	}); err == nil || !strings.Contains(err.Error(), "model and provider/base-url are required") {
		t.Fatalf("expected missing model error for empty models.json without env keys, got %v", err)
	}
}

func TestDaemonExplicitSystemPromptOverridePreserved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	homeDir := t.TempDir()
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(homeDir, "AGENTS.md"), []byte("SHOULD_NOT_OVERRIDE"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var captured []string
	prov := &ctxScriptedProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		mu.Lock()
		captured = append(captured, req.System)
		mu.Unlock()
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            homeDir,
		Provider:           prov,
		Model:              "test-model",
		System:             "FACTORY_EXPLICIT_SYSTEM",
		DefaultSandboxMode: "read-only",
	})

	// 1. Factory-level System override preserved.
	s1, err := factory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "sys-override-cfg",
		SessionDB: filepath.Join(t.TempDir(), "s1.sqlite"),
		CWD:       workDir,
	})
	if err != nil {
		t.Fatalf("OpenSession cfg override: %v", err)
	}
	defer s1.Close()
	if err := s1.PromptMessageWithKey(ctx, "k1", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "hi"}}}); err != nil {
		t.Fatal(err)
	}

	// 2. Per-session params.System override takes precedence over factory System.
	s2, err := factory.OpenSession(ctx, daemon.SessionOpenParams{
		SessionID: "sys-override-params",
		SessionDB: filepath.Join(t.TempDir(), "s2.sqlite"),
		CWD:       workDir,
		System:    "PARAMS_EXPLICIT_SYSTEM",
	})
	if err != nil {
		t.Fatalf("OpenSession params override: %v", err)
	}
	defer s2.Close()
	if err := s2.PromptMessageWithKey(ctx, "k2", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "hi"}}}); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	got := slices.Clone(captured)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 captured prompts, got %d", len(got))
	}
	if got[0] != "FACTORY_EXPLICIT_SYSTEM" {
		t.Fatalf("factory system override broken: got %q", got[0])
	}
	if got[1] != "PARAMS_EXPLICIT_SYSTEM" {
		t.Fatalf("params system override broken: got %q", got[1])
	}
}

type noopSandboxRunner struct{}

func (noopSandboxRunner) Kind() string { return "noop" }
func (noopSandboxRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{}, nil
}
func (noopSandboxRunner) Close() error { return nil }

func TestLegacyDaemonDBRowsDecodeToOrthogonalPolicyWithSubagentTools(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	store, err := daemon.OpenStore(ctx, filepath.Join(root, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	// Verify empty defaults converge to workspace-write across Store methods.
	if err := store.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID: "default-run",
		SessionDB: filepath.Join(root, "default-run.sqlite"),
		CWD:       workDir,
	}); err != nil {
		t.Fatal(err)
	}
	defRun, ok, err := store.GetSupervisedRun(ctx, "default-run")
	if err != nil || !ok || defRun.ActiveExecMode != string(policy.SandboxWorkspaceWrite) {
		t.Fatalf("UpsertSupervisedRun default ActiveExecMode = %q (ok=%v err=%v), want workspace-write", defRun.ActiveExecMode, ok, err)
	}
	defJob, err := store.AddScheduledJob(ctx, daemon.ScheduledJob{
		ID:        "default-job",
		Schedule:  "@every 1h",
		CWD:       workDir,
		Prompt:    "check",
		Enabled:   true,
		NextRunAt: time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano),
	})
	if err != nil || defJob.ExecMode != string(policy.SandboxWorkspaceWrite) {
		t.Fatalf("AddScheduledJob default ExecMode = %q (err=%v), want workspace-write", defJob.ExecMode, err)
	}

	// Verify legacy daemon.db rows ("host", "readonly", "sandbox") with
	// policy_snapshot_version=0 and empty active_policy_json decode cleanly into
	// SandboxMode while keeping v3 subagent roles active.
	prov := &ctxScriptedProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:  homeDir,
		Provider: prov,
		Model:    "test-model",
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return noopSandboxRunner{}, nil
		},
	})

	cases := []struct {
		legacyMode string
		wantMode   policy.SandboxMode
	}{
		{"host", policy.SandboxDangerFullAccess},
		{"readonly", policy.SandboxReadOnly},
		{"sandbox", policy.SandboxWorkspaceWrite},
	}

	type snapshotGetter interface {
		ActivePolicySnapshot() (int, string)
	}

	for _, tc := range cases {
		sid := "legacy-" + tc.legacyMode
		sessDB := filepath.Join(root, sid+".sqlite")
		if err := store.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             sid,
			SessionDB:             sessDB,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateIdle,
			ActiveExecMode:        tc.legacyMode,
			PolicySnapshotVersion: 0,
			ActivePolicyJSON:      "",
		}); err != nil {
			t.Fatalf("UpsertSupervisedRun(%s): %v", tc.legacyMode, err)
		}
		run, ok, err := store.GetSupervisedRun(ctx, sid)
		if err != nil || !ok {
			t.Fatalf("GetSupervisedRun(%s): ok=%v err=%v", sid, ok, err)
		}

		params := daemon.SessionOpenParams{
			SessionID: run.SessionID,
			SessionDB: run.SessionDB,
			CWD:       run.CWD,
			Source:    run.Source,
			ExecMode:  run.ActiveExecMode,
			Model:     "test-model",
		}
		sess, err := factory.OpenSession(ctx, params)
		if err != nil {
			t.Fatalf("OpenSession(%s): %v", tc.legacyMode, err)
		}
		if sess.ExecMode() != string(tc.wantMode) {
			_ = sess.Close()
			t.Fatalf("legacy %q: ExecMode() = %q, want %q", tc.legacyMode, sess.ExecMode(), tc.wantMode)
		}
		sg, ok := sess.(snapshotGetter)
		if !ok {
			_ = sess.Close()
			t.Fatalf("legacy %q: session does not implement ActivePolicySnapshot", tc.legacyMode)
		}
		ver, snapJSON := sg.ActivePolicySnapshot()
		if ver != policy.PolicySnapshotVersion || snapJSON == "" {
			_ = sess.Close()
			t.Fatalf("legacy %q: unexpected snapshot ver=%d json=%q", tc.legacyMode, ver, snapJSON)
		}
		eff, err := policy.UnmarshalSnapshot(snapJSON)
		if err != nil {
			_ = sess.Close()
			t.Fatalf("legacy %q: UnmarshalSnapshot: %v", tc.legacyMode, err)
		}
		if eff.SandboxMode != tc.wantMode || !eff.AgentsEnabled {
			_ = sess.Close()
			t.Fatalf("legacy %q: decoded policy = %+v, want mode=%q agentsEnabled=true", tc.legacyMode, eff, tc.wantMode)
		}
		_ = sess.Close()

		tools, closer, err := factory.BuildToolCatalog(ctx, params)
		if err != nil {
			t.Fatalf("BuildToolCatalog(%s): %v", tc.legacyMode, err)
		}
		foundSpawn := false
		for _, tl := range tools {
			if tl.Spec().Name == "spawn_subagent" {
				if v, ok := tl.(durablesession.ToolVersion); ok && v.DurableToolVersion() == "4/tree/spawn_subagent" {
					foundSpawn = true
				}
			}
		}
		if closer != nil {
			_ = closer()
		}
		if !foundSpawn {
			t.Fatalf("legacy %q: expected scoped spawn_subagent (4/tree/spawn_subagent) to stay enabled", tc.legacyMode)
		}
	}
}
