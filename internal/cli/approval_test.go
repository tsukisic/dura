package cli

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/tui"
	"github.com/tsukisic/dura/workspace"
)

func TestCLIApprovalFlagParsing(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, valid := range []string{"auto", "external", "ask"} {
		opts, err := parseOptions([]string{"--approval", valid}, io.Discard)
		if err != nil || opts.approvalMode != valid {
			t.Fatalf("parseOptions(--approval %s) = (%q, %v)", valid, opts.approvalMode, err)
		}
	}
	if _, err := parseOptions([]string{"--approval", "bogus"}, io.Discard); err == nil {
		t.Fatal("expected error for --approval bogus")
	}
}

func TestCLIApprovalDefaultsAndSettingsOverride(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)

	// 1. Interactive TUI without settings.json approvalMode defaults to external.
	res, err := resources.Load(cwd, home, true)
	if err != nil {
		t.Fatal(err)
	}
	resolvedTUI, err := resolvePolicyFromCLI(options{}, res, home, nil, true)
	if err != nil || resolvedTUI.ApprovalMode != policy.ApprovalExternal {
		t.Fatalf("interactive TUI default = (%q, %v), want external", resolvedTUI.ApprovalMode, err)
	}

	// 2. Non-interactive mode without flag defaults to auto.
	resolvedNI, err := resolvePolicyFromCLI(options{print: true}, res, home, nil, false)
	if err != nil || resolvedNI.ApprovalMode != policy.ApprovalAuto {
		t.Fatalf("non-interactive default = (%q, %v), want auto", resolvedNI.ApprovalMode, err)
	}

	// 3. settings.json "approvalMode": "auto" overrides interactive TUI default.
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"auto"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resOverride, err := resources.Load(cwd, home, true)
	if err != nil {
		t.Fatal(err)
	}
	resolvedOverride, err := resolvePolicyFromCLI(options{}, resOverride, home, nil, true)
	if err != nil || resolvedOverride.ApprovalMode != policy.ApprovalAuto {
		t.Fatalf("settings.json auto override = (%q, %v), want auto", resolvedOverride.ApprovalMode, err)
	}

	// 4. Explicit --approval ask overrides both settings.json and non-interactive default.
	resolvedFlag, err := resolvePolicyFromCLI(options{approvalMode: "ask"}, resOverride, home, nil, false)
	if err != nil || resolvedFlag.ApprovalMode != policy.ApprovalAsk {
		t.Fatalf("explicit --approval ask = (%q, %v), want ask", resolvedFlag.ApprovalMode, err)
	}
}

type approvalToolScriptProvider struct {
	mu    sync.Mutex
	calls int
	fn    func(call int, req agent.Request) agent.Reply
}

func (p *approvalToolScriptProvider) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	p.mu.Lock()
	p.calls++
	n := p.calls
	p.mu.Unlock()
	return p.fn(n, req), nil
}

func TestCLISlashModeApprovalAndTUIDialogAndNonInteractiveFailClosed(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	cwd := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)

	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}

	// Part A: Interactive TUI session with tui.UI dialog + /mode approval=... + memory clearing.
	var toolCallSeq atomic.Int64
	prov := &approvalToolScriptProvider{
		fn: func(_ int, req agent.Request) agent.Reply {
			last := req.Messages[len(req.Messages)-1]
			if last.Role == "tool" {
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "tool:" + last.Content[0].Text}}, StopReason: "stop"}
			}
			id := "c" + string(rune('0'+toolCallSeq.Add(1)))
			switch strings.TrimSpace(last.Content[0].Text) {
			case "edit":
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        id,
						Name:      "edit",
						Arguments: json.RawMessage(`{"path":"hello.txt","content":"from-tui"}`),
					}},
				}
			case "bash":
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        id,
						Name:      "bash",
						Arguments: json.RawMessage(`{"command":"echo ok"}`),
					}},
				}
			default:
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "done"}}, StopReason: "stop"}
			}
		},
	}

	routes := newModelRoutes(reg)
	routes.newProvider = func(provider.Config) (agent.Provider, error) { return prov, nil }

	ws, err := workspace.Open(ctx, "", "durable", sdk.Config{
		CWD:      cwd,
		Provider: routes,
		Model:    defaultModel,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	ui := tui.NewUI()
	defer ui.Close()
	reqs := ui.Requests()

	commands := &commandSet{
		session:     ws,
		routes:      routes,
		dir:         filepath.Join(home, "sessions"),
		launchCWD:   cwd,
		interactive: true,
	}
	host := &toolHost{
		cwd:      cwd,
		home:     home,
		options:  options{sandboxMode: "danger-full-access", offline: true},
		stderr:   io.Discard,
		target:   ws,
		commands: commands,
		ui:       ui,
	}
	defer func() { _ = host.close() }()
	commands.host = host

	res := &resources.Resources{CWD: cwd, Home: home, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	// Default interactive TUI approval mode must be "external".
	status, err := commands.Run(ctx, "mode", "")
	if err != nil || !strings.Contains(status, "approval=external") {
		t.Fatalf("bare /mode = %q (err=%v), want approval=external", status, err)
	}

	// Capture UI select dialogs.
	var (
		dialogMu   sync.Mutex
		dialogOpts [][]string
	)
	doneUI := make(chan struct{})
	go func() {
		defer close(doneUI)
		for {
			select {
			case call := <-reqs:
				dialogMu.Lock()
				dialogOpts = append(dialogOpts, slices.Clone(call.Request.Options))
				dialogMu.Unlock()
				// Pick "Always allow (...)" when available, otherwise "Allow once".
				ans := call.Request.Options[0]
				if len(call.Request.Options) >= 2 && strings.HasPrefix(call.Request.Options[1], "Always allow") {
					ans = call.Request.Options[1]
				}
				call.Respond(tui.UIResponse{Value: &ans})
			case <-ui.Done():
				return
			}
		}
	}()

	// 1. In external + danger-full-access, write triggers 4-option TUI dialog and remembers directory.
	if err := ws.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "edit"}}}); err != nil {
		t.Fatalf("first write prompt: %v", err)
	}
	// Second write hits remembered allow (no new dialog).
	if err := ws.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "edit"}}}); err != nil {
		t.Fatalf("second write prompt: %v", err)
	}
	// Bash triggers 2-option TUI dialog ONLY.
	if err := ws.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "bash"}}}); err != nil {
		t.Fatalf("bash prompt: %v", err)
	}

	// 2. /mode approval=ask switches mode AND clears remembered approval memory.
	out, err := commands.Run(ctx, "mode", "approval=ask")
	if err != nil || !strings.Contains(out, "approval=ask") {
		t.Fatalf("/mode approval=ask = %q, err=%v", out, err)
	}
	// Write must prompt AGAIN after approval mode switch!
	if err := ws.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "edit"}}}); err != nil {
		t.Fatalf("write after /mode approval=ask: %v", err)
	}

	// 3. /mode approval=auto disables prompts.
	out, err = commands.Run(ctx, "mode", "approval=auto")
	if err != nil || !strings.Contains(out, "approval=auto") {
		t.Fatalf("/mode approval=auto = %q, err=%v", out, err)
	}
	if err := ws.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "bash"}}}); err != nil {
		t.Fatalf("bash in approval=auto: %v", err)
	}

	ui.Close()
	<-doneUI

	dialogMu.Lock()
	gotDialogs := slices.Clone(dialogOpts)
	dialogMu.Unlock()
	if len(gotDialogs) != 3 {
		t.Fatalf("expected 3 TUI dialogs (write + bash + write after mode switch), got %d: %v", len(gotDialogs), gotDialogs)
	}
	if len(gotDialogs[0]) != 4 {
		t.Fatalf("write dialog options = %v, want 4 options", gotDialogs[0])
	}
	if !slices.Equal(gotDialogs[1], []string{"Allow once", "Reject once"}) {
		t.Fatalf("bash dialog options = %v, want 2 options [Allow once Reject once]", gotDialogs[1])
	}
	if len(gotDialogs[2]) != 4 {
		t.Fatalf("post-switch write dialog options = %v, want 4 options", gotDialogs[2])
	}

	// Part B: Non-interactive mode with explicit --approval ask MUST fail closed (no UI).
	niDir := t.TempDir()
	niWS, err := workspace.Open(ctx, "", "durable", sdk.Config{
		CWD:      niDir,
		Provider: routes,
		Model:    defaultModel,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = niWS.Close() }()
	niCommands := &commandSet{session: niWS, routes: routes, dir: filepath.Join(home, "sessions"), launchCWD: niDir, interactive: false}
	niHost := &toolHost{
		cwd:      niDir,
		home:     home,
		options:  options{sandboxMode: "danger-full-access", approvalMode: "ask", print: true, offline: true},
		stderr:   io.Discard,
		target:   niWS,
		commands: niCommands,
		ui:       nil, // no TUI frontend!
	}
	defer func() { _ = niHost.close() }()
	niCommands.host = niHost
	if err := niHost.installExecution(ctx, &resources.Resources{CWD: niDir, Home: home, Settings: map[string]json.RawMessage{}}, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("ni installExecution: %v", err)
	}
	if err := niWS.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "edit"}}}); err != nil {
		t.Fatalf("ni prompt: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(niDir, "hello.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("non-interactive --approval ask must fail closed and not write file, statErr=%v", statErr)
	}
	// Verify the tool denial message mentions interactive frontend unavailable.
	var sawUnavailable bool
	for _, msg := range niWS.Messages() {
		if msg.Role == "tool" {
			for _, b := range msg.Content {
				if strings.Contains(b.Text, toolruntime.ErrApprovalPrompterUnavailable.Error()) {
					sawUnavailable = true
				}
			}
		}
	}
	if !sawUnavailable {
		t.Fatalf("expected fail-closed denial mentioning %q in tool messages: %+v", toolruntime.ErrApprovalPrompterUnavailable.Error(), niWS.Messages())
	}
}

type stubDirectMCPTool struct {
	name string
}

func (s stubDirectMCPTool) Spec() agent.ToolSpec { return agent.ToolSpec{Name: s.name} }
func (s stubDirectMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}

func TestCLIProjectSwitchApprovalNarrowingAndMCPFallbackLookup(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	projA := t.TempDir()
	projB := t.TempDir()
	projC := t.TempDir()
	projD := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)

	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"auto"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for dir, cfg := range map[string]string{
		projC: `{"approvalMode":"ask"}`,
		projD: `{"approvalMode":"auto"}`,
	} {
		duraDir := filepath.Join(dir, ".dura")
		if err := os.MkdirAll(duraDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(duraDir, "settings.json"), []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	host := &toolHost{
		cwd:      projA,
		home:     home,
		options:  options{offline: true},
		stderr:   io.Discard,
		commands: &commandSet{interactive: true},
	}

	loadRes := func(dir string) *resources.Resources {
		res, err := resources.Load(dir, home, true)
		if err != nil {
			t.Fatalf("resources.Load(%s): %v", dir, err)
		}
		return res
	}

	// Start in projA -> approval=auto from user settings.json.
	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projA), nil); err != nil {
		t.Fatalf("init projA: %v", err)
	}
	if host.currentApprovalMode() != policy.ApprovalAuto {
		t.Fatalf("projA approval = %q, want auto", host.currentApprovalMode())
	}
	host.runtime.approvalState.Remember("mcp:srv__op", true)

	// Switch to projB (no project approvalMode) -> clears memory, preserves active mode.
	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projB), nil); err != nil {
		t.Fatalf("switch projB: %v", err)
	}
	if host.currentApprovalMode() != policy.ApprovalAuto {
		t.Fatalf("projB approval = %q, want auto", host.currentApprovalMode())
	}
	if a, r := host.runtime.approvalState.Lookup("mcp:srv__op"); a || r {
		t.Fatal("project switch must clear remembered approval memory")
	}

	// Switch to projC (project approvalMode=ask) -> narrows auto -> ask.
	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projC), nil); err != nil {
		t.Fatalf("switch projC: %v", err)
	}
	if host.currentApprovalMode() != policy.ApprovalAsk {
		t.Fatalf("projC approval = %q, want ask (project narrow-only)", host.currentApprovalMode())
	}

	// Switch to projD (project approvalMode=auto) -> must NOT relax ask -> auto.
	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projD), nil); err != nil {
		t.Fatalf("switch projD: %v", err)
	}
	if host.currentApprovalMode() != policy.ApprovalAsk {
		t.Fatalf("projD approval = %q, want ask (must not relax)", host.currentApprovalMode())
	}

	// lookupTool falls back to raw mcpTools when active tools only expose deferred mcp_tool_call.
	rawMCP := stubDirectMCPTool{name: "srv__read_status"}
	host.runtime.tools = nil
	host.runtime.mcpTools = []agent.Tool{rawMCP}
	if got := host.lookupTool("srv__read_status"); got == nil || got.Spec().Name != "srv__read_status" {
		t.Fatalf("lookupTool fallback to mcpTools failed: got %v", got)
	}
}
