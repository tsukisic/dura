package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/workspace"
)

func TestModeHotSwitchHostContainedJournalReadOnlyAndTrace(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)

	// No git repo or container required: single-file ReplayContained works in arbitrary directories.
	if err := os.WriteFile(filepath.Join(cwd, "app.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Mock gateway exposing /v1/models and same-origin /mcp with readOnlyHint annotations.
	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"chat-default"}]}`)
		case "/mcp":
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			switch req.Method {
			case "initialize":
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/list":
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[
					{"name":"search_knowledge","description":"read","annotations":{"readOnlyHint":true}},
					{"name":"save_knowledge","description":"write"}
				]}}`, *req.ID)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer gwSrv.Close()

	modelsJSON, err := json.Marshal(map[string]any{
		"endpoints": map[string]any{
			"gateway": map[string]any{
				"baseUrl":       gwSrv.URL + "/v1",
				"sameOriginMCP": true,
				"api":           "openai-responses",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	modelsPath := provider.ModelConfigPath(home)
	if err := os.WriteFile(modelsPath, modelsJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	reg, discErr, err := provider.LoadDiscoveredRegistry(ctx, modelsPath)
	if err != nil || discErr != nil {
		t.Fatalf("LoadDiscoveredRegistry: err=%v discErr=%v", err, discErr)
	}
	routes := newModelRoutes(reg)

	tracePath := filepath.Join(home, "trace.jsonl")
	s, err := workspace.Open(ctx, "", "durable", sdk.Config{
		CWD:      cwd,
		Provider: routes,
		Model:    "gateway/chat-default",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	commands := &commandSet{session: s, routes: routes, dir: filepath.Join(home, "sessions"), launchCWD: cwd}
	opts := options{
		sandboxMode: "danger-full-access",
		traceFile:   tracePath,
		subagents:   true,
		tools:       "read,edit,bash",
	}
	host := &toolHost{cwd: cwd, home: home, options: opts, stderr: io.Discard, target: s, commands: commands}
	defer host.close()
	commands.host = host

	res := &resources.Resources{CWD: cwd, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	// Configured mode must be danger-full-access + status badge [danger-full-access].
	if got := commands.StatusBadge(); got != "[danger-full-access]" {
		t.Fatalf("expected [danger-full-access] badge, got %q", got)
	}
	if len(host.runtime.mcpTools) != 2 {
		t.Fatalf("expected 2 auto-discovered same-origin MCP tools, got %d", len(host.runtime.mcpTools))
	}

	// Default host mode exposes 3-tier durable replay policies out of the box:
	// read -> ReplaySafe, edit -> ReplayContained (file-journal), bash -> ReplayUnsafe.
	hostTools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]agent.Tool{}
	for _, tl := range hostTools {
		byName[tl.Spec().Name] = tl
	}
	if rp, ok := byName["read"].(agent.ReplaySafeTool); !ok || !rp.ReplaySafe() {
		t.Fatal("host read must be ReplaySafe")
	}
	for _, name := range []string{"edit"} {
		rp, ok := byName[name].(durable.ToolReplayPolicy)
		if !ok || rp.ReplayPolicy() != durable.ReplayContained {
			t.Fatalf("host %s must declare ReplayContained", name)
		}
	}
	if rp, ok := byName["bash"].(durable.ToolReplayPolicy); ok && rp.ReplayPolicy() != durable.ReplayUnsafe {
		t.Fatalf("host bash must stay ReplayUnsafe, got %q", rp.ReplayPolicy())
	}
	if _, err := byName["edit"].Execute(ctx, json.RawMessage(`{"path":"app.txt","edits":[{"oldText":"hello","newText":"hello host"}]}`), nil); err != nil {
		t.Fatalf("host edit: %v", err)
	}
	realBytes, _ := os.ReadFile(filepath.Join(cwd, "app.txt"))
	if string(realBytes) != "hello host\n" {
		t.Fatalf("host edit did not update file: %q", string(realBytes))
	}

	// Hot-switch danger-full-access -> read-only: edit and writable MCP tool must disappear.
	out, err := commands.Run(ctx, "mode", "read-only")
	if err != nil || !strings.Contains(out, "mode=read-only") || commands.StatusBadge() != "[read-only]" {
		t.Fatalf("/mode read-only: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}
	roTools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	roSet := map[string]bool{}
	for _, tl := range roTools {
		roSet[tl.Spec().Name] = true
	}
	if roSet["edit"] || roSet["save_knowledge"] {
		t.Fatalf("read-only mode leaked write tools: %+v", roSet)
	}
	if !roSet["read"] || !roSet["search_knowledge"] || !roSet["spawn_subagent"] || !roSet["wait_subagents"] || !roSet["inspect_subagent"] || !roSet["cancel_subagent"] || !roSet["send_subagent"] {
		t.Fatalf("read-only mode missing expected read/subagent tools: %+v", roSet)
	}

	// Switching to workspace-write mode succeeds and updates status badge.
	out, err = commands.Run(ctx, "mode", "workspace-write")
	if err != nil || !strings.Contains(out, "mode=workspace-write") || commands.StatusBadge() != "[workspace-write]" {
		t.Fatalf("/mode workspace-write: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// Unknown or retired legacy modes must be rejected cleanly.
	for _, bad := range []string{"nonexistent", "host", "readonly", "sandbox", "container"} {
		if _, err := commands.Run(ctx, "mode", bad); err == nil {
			t.Fatalf("expected /mode %s to fail", bad)
		}
	}

	// Switching back to danger-full-access succeeds cleanly.
	out, err = commands.Run(ctx, "mode", "danger-full-access")
	if err != nil || commands.StatusBadge() != "[danger-full-access]" {
		t.Fatalf("/mode danger-full-access: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /new read-only starts a clean session directly in read-only mode.
	out, err = commands.Run(ctx, "new", "read-only")
	if err != nil || commands.StatusBadge() != "[read-only]" {
		t.Fatalf("/new read-only: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /trace reads trace events cleanly.
	_ = host.runtime.traceRec.Record(trace.Event{Kind: "agent_end", TraceID: "tr-demo", AgentID: "sub-1", ParentAgentID: "root", Status: "completed"})
	trOut, err := commands.Run(ctx, "trace", "tr-demo")
	if err != nil || !strings.Contains(trOut, "root -> sub-1") {
		t.Fatalf("/trace: out=%q err=%v", trOut, err)
	}
}

type cliEchoProvider struct{}

func (cliEchoProvider) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	last := req.Messages[len(req.Messages)-1].Content[0].Text
	return agent.Reply{Content: []agent.Block{{Type: "text", Text: "echo:" + last}}, StopReason: "stop"}, nil
}

func TestCLIModePolicyAndRewind(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)
	t.Setenv("HOME", home)

	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	routes := newModelRoutes(reg)

	s, err := workspace.Open(ctx, "", "durable", sdk.Config{
		CWD:      cwd,
		Provider: cliEchoProvider{},
		Model:    "test-model",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	commands := &commandSet{session: s, routes: routes, dir: filepath.Join(home, "sessions"), launchCWD: cwd}
	host := &toolHost{
		cwd: cwd, home: home,
		options:  options{sandboxMode: "workspace-write", offline: true},
		stderr:   io.Discard,
		target:   s,
		commands: commands,
	}
	defer host.close()
	commands.host = host

	res := &resources.Resources{CWD: cwd, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	// 1. Bare /mode prints all interactive policy dimensions (including approval).
	bare, err := commands.Run(ctx, "mode", "")
	if err != nil || bare != "mode=workspace-write net=off agents=on approval=auto" {
		t.Fatalf("bare /mode = %q, err=%v", bare, err)
	}

	// 2. Policy hot-switch toggles mode, net, and agents simultaneously.
	sw, err := commands.Run(ctx, "mode", "read-only net=on agents=off")
	if err != nil || sw != "mode=read-only net=on agents=off approval=auto" {
		t.Fatalf("policy /mode = %q, err=%v", sw, err)
	}
	tools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range tools {
		if tl.Spec().Name == "spawn_subagent" || tl.Spec().Name == "spawn_agent" {
			t.Fatalf("expected subagent tools disabled with agents=off, found %q", tl.Spec().Name)
		}
	}

	// 3. /rewind (list, default 1-turn, entry_id jump back, past turn 1 to root).
	if _, err := s.SetExecution(cliEchoProvider{}, "", nil); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []string{"first turn", "second turn"} {
		if err := s.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: msg}}}); err != nil {
			t.Fatal(err)
		}
	}
	head2 := s.Head()

	listOut, err := commands.Run(ctx, "rewind", "list")
	if err != nil || !strings.Contains(listOut, "second turn") || !strings.Contains(listOut, "first turn") {
		t.Fatalf("/rewind list = %q, err=%v", listOut, err)
	}
	rw1, err := commands.Run(ctx, "rewind", "")
	if err != nil || !strings.Contains(rw1, "Rewound 1 user turn") || len(s.Messages()) != 2 {
		t.Fatalf("/rewind default: out=%q msgs=%d err=%v", rw1, len(s.Messages()), err)
	}
	jumpOut, err := commands.Run(ctx, "rewind", head2)
	if err != nil || !strings.Contains(jumpOut, head2) || len(s.Messages()) != 4 {
		t.Fatalf("/rewind <head2>: out=%q msgs=%d err=%v", jumpOut, len(s.Messages()), err)
	}
	if _, err := commands.Run(ctx, "rewind", "10"); err != nil || len(s.Messages()) != 0 {
		t.Fatalf("/rewind 10 to root: msgs=%d err=%v", len(s.Messages()), err)
	}
}
