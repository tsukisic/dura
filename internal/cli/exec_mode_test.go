package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/trace"
	"github.com/tsukisic/gopi/workspace"
)

func TestModeHotSwitchGuardrailDiffApplyNewAndTrace(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	home := t.TempDir()

	// Initialize a minimal git repo so `/diff apply` (git apply) works cleanly.
	_ = exec.Command("git", "init", cwd).Run()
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
		sandboxImage: "nginx:1.27-alpine",
		traceFile:    tracePath,
		subagents:    true,
		tools:        "read,write,edit,bash",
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

	// Hot-switch host -> readonly: write/edit/bash and write MCP tool must disappear.
	out, err := commands.Run(ctx, "mode", "readonly")
	if err != nil || !strings.Contains(out, "mode=readonly") || commands.StatusBadge() != "[readonly]" {
		t.Fatalf("/mode readonly: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}
	roTools, err := host.buildModeTools(res, routes)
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
	if !roSet["read"] || !roSet["search_knowledge"] || !roSet["spawn_subagents"] {
		t.Fatalf("readonly mode missing expected read/subagent tools: %+v", roSet)
	}

	// Hot-switch readonly -> sandbox.
	out, err = commands.Run(ctx, "mode", "sandbox")
	if err != nil || !strings.Contains(out, "mode=sandbox") || commands.StatusBadge() != "[sandbox]" {
		t.Fatalf("/mode sandbox: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// Mutate file inside private sandbox copy; real cwd must stay untouched.
	workDir, err := host.runtime.sandboxWS.WorkDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "app.txt"), []byte("hello sandbox\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Leaving sandbox with unapplied diff must be blocked unless explicitly discarded.
	if _, err := commands.Run(ctx, "mode", "host"); err == nil || !strings.Contains(err.Error(), "unapplied changes") {
		t.Fatalf("expected unapplied diff guardrail error, got %v", err)
	}

	// /diff displays unified diff, /diff apply applies it to real checkout.
	diffOut, err := commands.Run(ctx, "diff", "")
	if err != nil || !strings.Contains(diffOut, "-hello") || !strings.Contains(diffOut, "+hello sandbox") {
		t.Fatalf("unexpected /diff output: %q err=%v", diffOut, err)
	}
	if _, err := commands.Run(ctx, "diff", "apply"); err != nil {
		t.Fatalf("/diff apply: %v", err)
	}
	realBytes, _ := os.ReadFile(filepath.Join(cwd, "app.txt"))
	if string(realBytes) != "hello sandbox\n" {
		t.Fatalf("real checkout not updated by /diff apply: %q", string(realBytes))
	}

	// Explicit discard allows switching back to host cleanly.
	out, err = commands.Run(ctx, "mode", "host discard")
	if err != nil || commands.StatusBadge() != "[host]" {
		t.Fatalf("/mode host discard: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /new sandbox starts a clean session directly in sandbox mode.
	out, err = commands.Run(ctx, "new", "sandbox")
	if err != nil || commands.StatusBadge() != "[sandbox]" {
		t.Fatalf("/new sandbox: out=%q badge=%q err=%v", out, commands.StatusBadge(), err)
	}

	// /trace reads trace events cleanly.
	_ = host.runtime.traceRec.Record(trace.Event{Kind: "agent_end", TraceID: "tr-demo", AgentID: "sub-1", ParentAgentID: "root", Status: "completed"})
	trOut, err := commands.Run(ctx, "trace", "tr-demo")
	if err != nil || !strings.Contains(trOut, "root -> sub-1") {
		t.Fatalf("/trace: out=%q err=%v", trOut, err)
	}
}
