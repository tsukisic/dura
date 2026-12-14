package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

type cliStubProvider struct {
	text string
}

func (p cliStubProvider) Stream(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	blk := agent.Block{Type: "text", Text: p.text}
	if err := emit(blk); err != nil {
		return agent.Reply{}, err
	}
	return agent.Reply{StopReason: "stop", Content: []agent.Block{blk}}, nil
}

// TestP1_Hook_2_FailedProjectSwitchPreservesOriginalHooksAndPool verifies:
// 1. P1-Hook-2: When switching to another project fails, original project's hooks remain installed on target & runtime.
// 2. P1-Tree-1: toolHost reuses the single initial *orchestrate.Pool from treeMgr instead of creating a second Pool.
func TestP1_Hook_2_FailedProjectSwitchPreservesOriginalHooksAndPool(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	home := t.TempDir()
	projA := t.TempDir()
	projB := t.TempDir()

	// Project A has a valid BeforePrompt hook that injects a marker.
	if err := os.MkdirAll(filepath.Join(projA, ".dura"), 0o700); err != nil {
		t.Fatal(err)
	}
	projASettings := `{
		"hooks": {
			"beforePrompt": [
				{"name": "proj-a-hook", "command": "sh", "args": ["-c", "printf '{\"additionalContext\":\"FROM_PROJECT_A\"}'"]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(projA, ".dura", "settings.json"), []byte(projASettings), 0o600); err != nil {
		t.Fatal(err)
	}

	// Project B has NO hooks (or different hooks), and switching will fail at switchSession.
	resA, err := resources.Load(projA, home, true)
	if err != nil {
		t.Fatal(err)
	}
	resB, err := resources.Load(projB, home, true)
	if err != nil {
		t.Fatal(err)
	}

	initialPool := orchestrate.NewPool(orchestrate.PoolConfig{
		MaxConcurrency: 4,
		AllowedMode:    codingtools.ModeExecute,
	})
	treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:              initialPool,
		Provider:          cliStubProvider{text: "ok"},
		Model:             "m",
		WorkDir:           projA,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})

	dbPath := filepath.Join(t.TempDir(), "a.sqlite")
	ws, err := workspace.OpenWithOptions(ctx, dbPath, "durable", sdk.Config{
		CWD:      projA,
		Provider: cliStubProvider{text: "ok"},
		Model:    "m",
	}, workspace.Options{SessionOptions: treeMgr.SessionOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	routes := &modelRoutes{}
	commands := &commandSet{session: ws, routes: routes}
	var stderr bytes.Buffer
	host := &toolHost{
		cwd:      projA,
		home:     home,
		options:  options{offline: true, noTools: true},
		stderr:   &stderr,
		target:   ws,
		commands: commands,
		treeMgr:  treeMgr,
	}

	// Step 1: Initial installation for Project A.
	if err := host.installExecution(ctx, resA, routes, trustAllowed, "m", nil); err != nil {
		t.Fatalf("installExecution Project A: %v", err)
	}
	// Verify P1-Tree-1: single Pool reused (exact same pointer, no double Pool!).
	if host.runtime.pool != initialPool || host.runtime.treeMgr.Pool() != initialPool {
		t.Fatal("expected toolHost and treeMgr to reuse the exact single initial *Pool instance")
	}
	origAdapter := host.runtime.hookAdapter
	if origAdapter == nil {
		t.Fatal("expected Project A hook adapter to be installed")
	}

	// Step 2: Simulate project switch to Project B where switchSession FAILS!
	switchErr := errors.New("simulated target session open failure")
	failingSwitch := func(string, agent.Provider, string, []agent.Tool) (<-chan struct{}, error) {
		return nil, switchErr
	}
	if err := host.installExecution(ctx, resB, routes, trustAllowed, "m", failingSwitch); !errors.Is(err, switchErr) {
		t.Fatalf("expected switchErr, got %v", err)
	}

	// Original Project A hook adapter MUST still be intact!
	if host.runtime.hookAdapter != origAdapter {
		t.Fatal("failed project switch clobbered original Project A hookAdapter")
	}
	if !host.runtime.hooksConfigured {
		t.Fatal("failed project switch cleared hooksConfigured")
	}

	// Verify Project A's BeforePrompt hook STILL fires on the active session after the failed switch!
	var sawReq agent.Request
	captureProv := &captureRequestProvider{inner: cliStubProvider{text: "ok"}, captured: &sawReq}
	if _, err := ws.SetExecution(captureProv, "BASE", nil); err != nil {
		t.Fatal(err)
	}
	if err := ws.Prompt(ctx, "hello after failed switch"); err != nil {
		t.Fatalf("Prompt after failed switch: %v", err)
	}
	if sawReq.System != "BASE" {
		t.Fatalf("expected constant system prompt BASE, got %q", sawReq.System)
	}
	var foundPromptCtx bool
	for _, m := range sawReq.Messages {
		if m.Role != "user" {
			continue
		}
		for _, blk := range m.Content {
			if blk.Type == "text" && bytes.Contains([]byte(blk.Text), []byte("<prompt_context>")) && bytes.Contains([]byte(blk.Text), []byte("FROM_PROJECT_A")) {
				foundPromptCtx = true
				break
			}
		}
	}
	if !foundPromptCtx {
		t.Fatalf("original Project A BeforePrompt hook was lost after failed switch; messages=%+v", sawReq.Messages)
	}
}

type captureRequestProvider struct {
	inner    agent.Provider
	captured *agent.Request
}

func (p *captureRequestProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	*p.captured = req
	return p.inner.Stream(ctx, req, emit)
}
