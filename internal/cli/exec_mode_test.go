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

	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.ConfigureCLI(ctx, "gateway", provider.Config{
		API: provider.OpenAIResponses, BaseURL: gwSrv.URL + "/v1",
	}, true, false); err != nil {
		t.Fatal(err)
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
		execMode:  "host",
		traceFile: tracePath,
		subagents: true,
		tools:     "read,write,edit,bash",
	}
	host := &toolHost{cwd: cwd, home: home, options: opts, stderr: io.Discard, target: s, commands: commands}
	defer host.close()
	commands.host = host

	res := &resources.Resources{CWD: cwd, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	// Default mode must be host + status badge [host].
	if got := commands.StatusBadge(); got != "[host]" {
		t.Fatalf("expected [host] badge, got %q", got)
	}
	if len(host.runtime.mcpTools) != 2 {
		t.Fatalf("expected 2 auto-discovered same-origin MCP tools, got %d", len(host.runtime.mcpTools))
	}

	// Default host mode exposes 3-tier durable replay policies out of the box:
	// read -> ReplaySafe, write/edit -> ReplayContained (file-journal), bash -> ReplayUnsafe.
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
	for _, name := range []string{"write", "edit"} {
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

	// Hot-switch host -> readonly: write/edit/bash and write MCP tool must disappear.
	out, err := commands.Run(ctx, "mode", "readonly")
	if err != nil || !strings.Contains(out, "mode=readonly") || commands.StatusBadge() != "[readonly]" {
		t.Fatalf("/mode readonly: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}
	roTools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	roSet := map[string]bool{}
	for _, tl := range roTools {
		roSet[tl.Spec().Name] = true
	}
	if roSet["bash"] || roSet["write"] || roSet["edit"] || roSet["save_knowledge"] {
		t.Fatalf("readonly mode leaked write tools: %+v", roSet)
	}
	if !roSet["read"] || !roSet["search_knowledge"] || !roSet["spawn_subagent"] || !roSet["wait_subagents"] || !roSet["inspect_subagent"] || !roSet["cancel_subagent"] || !roSet["send_subagent"] {
		t.Fatalf("readonly mode missing expected read/subagent tools: %+v", roSet)
	}

	// Switching to sandbox mode succeeds and updates status badge.
	out, err = commands.Run(ctx, "mode", "sandbox")
	if err != nil || !strings.Contains(out, "mode=sandbox") || commands.StatusBadge() != "[sandbox]" {
		t.Fatalf("/mode sandbox: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// Unknown mode must be rejected cleanly.
	if _, err := commands.Run(ctx, "mode", "nonexistent"); err == nil {
		t.Fatal("expected /mode nonexistent to fail")
	}

	// Switching back to host succeeds cleanly.
	out, err = commands.Run(ctx, "mode", "host")
	if err != nil || commands.StatusBadge() != "[host]" {
		t.Fatalf("/mode host: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /new readonly starts a clean session directly in readonly mode.
	out, err = commands.Run(ctx, "new", "readonly")
	if err != nil || commands.StatusBadge() != "[readonly]" {
		t.Fatalf("/new readonly: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /trace reads trace events cleanly.
	_ = host.runtime.traceRec.Record(trace.Event{Kind: "agent_end", TraceID: "tr-demo", AgentID: "sub-1", ParentAgentID: "root", Status: "completed"})
	trOut, err := commands.Run(ctx, "trace", "tr-demo")
	if err != nil || !strings.Contains(trOut, "root -> sub-1") {
		t.Fatalf("/trace: out=%q err=%v", trOut, err)
	}
}
