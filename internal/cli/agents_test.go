package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

type cliTestProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f cliTestProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

func TestWorkspaceReopenAutoRegistersSubagentDriverAndCLIAgentsCommands(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	home := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "cli-session.sqlite")

	var childRunningPhase atomic.Int32
	childStarted := make(chan struct{})
	var rootCalls atomic.Int32

	prov := cliTestProvider(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "worker-1" {
			if childRunningPhase.Load() == 0 {
				select {
				case <-childStarted:
				default:
					close(childStarted)
				}
				<-ctx.Done()
				return agent.Reply{}, ctx.Err()
			}
			return agent.Reply{
				StopReason: "stop",
				Content:    []agent.Block{{Type: "text", Text: "worker-1-recovered"}},
			}, nil
		}
		if rootCalls.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp1",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"worker-1","prompt":"analyze repo","wait":true}`),
				}},
			}, nil
		}
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: "parent-complete"}},
		}, nil
	})

	// Open session 1 through workspace.OpenWithOptions (exact same wiring as internal/cli/run.go).
	mgr1 := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:              orchestrate.NewPool(orchestrate.PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "test/m",
		WorkDir:           cwd,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	ws1, err := workspace.OpenWithOptions(ctx, dbPath, "durable", sdk.Config{
		CWD:      cwd,
		Provider: prov,
		Model:    "test/m",
		Tools:    mgr1.Tools(),
	}, workspace.Options{SessionOptions: mgr1.SessionOptions()})
	if err != nil {
		t.Fatalf("workspace.OpenWithOptions 1: %v", err)
	}

	promptDone := make(chan error, 1)
	go func() {
		promptDone <- ws1.Prompt(ctx, "spawn worker-1")
	}()
	<-childStarted

	// While worker-1 is actively running, `gopi agents --session <db>` MUST succeed lock-free!
	var cliOut, cliErr bytes.Buffer
	if err := agentsCommand(ctx, []string{"--session", dbPath}, &cliOut, &cliErr); err != nil {
		t.Fatalf("gopi agents while running: %v (stderr=%s)", err, cliErr.String())
	}
	if !strings.Contains(cliOut.String(), "worker-1") || !strings.Contains(cliOut.String(), "state=running") {
		t.Fatalf("unexpected running `gopi agents` output:\n%s", cliOut.String())
	}

	// Cleanly close ws1 while worker-1 is still in progress.
	if err := ws1.Close(); err != nil {
		t.Fatalf("ws1.Close: %v", err)
	}
	<-promptDone

	// Reopen via workspace.OpenWithOptions: dura.subagent.run definition is automatically ready
	// and Resume completes worker-1 without manual task registration!
	childRunningPhase.Store(1)
	mgr2 := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:              orchestrate.NewPool(orchestrate.PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "test/m",
		WorkDir:           cwd,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	ws2, err := workspace.OpenWithOptions(ctx, dbPath, "durable", sdk.Config{
		CWD:      cwd,
		Provider: prov,
		Model:    "test/m",
		Tools:    mgr2.Tools(),
	}, workspace.Options{SessionOptions: mgr2.SessionOptions()})
	if err != nil {
		t.Fatalf("workspace.OpenWithOptions 2: %v", err)
	}
	defer ws2.Close()

	if err := ws2.Resume(ctx); err != nil {
		t.Fatalf("ws2.Resume: %v", err)
	}

	// Verify /agents slash command through commandSet + toolHost.
	commands := &commandSet{session: ws2, dir: filepath.Join(home, "sessions"), launchCWD: cwd}
	host := &toolHost{
		cwd:      cwd,
		home:     home,
		options:  options{subagents: true},
		stderr:   io.Discard,
		target:   ws2,
		commands: commands,
		treeMgr:  mgr2,
	}
	commands.host = host
	commands.res = &resources.Resources{CWD: cwd}

	slashOut, err := commands.Run(ctx, "agents", "")
	if err != nil {
		t.Fatalf("/agents command failed: %v", err)
	}
	if !strings.Contains(slashOut, "worker-1") || !strings.Contains(slashOut, "state=completed") {
		t.Fatalf("unexpected /agents output:\n%s", slashOut)
	}

	// Verify `gopi agents --session <db> --json` and `--id worker-1`.
	var jsonOut, jsonErr bytes.Buffer
	if err := agentsCommand(ctx, []string{"--session", dbPath, "--id", "worker-1", "--json"}, &jsonOut, &jsonErr); err != nil {
		t.Fatalf("gopi agents --json: %v", err)
	}
	var parsed []orchestrate.AgentInspection
	if err := json.Unmarshal(jsonOut.Bytes(), &parsed); err != nil {
		t.Fatalf("decode gopi agents --json: %v\nraw=%s", err, jsonOut.String())
	}
	if len(parsed) != 1 || parsed[0].ID != "worker-1" || parsed[0].LastStatus != "completed" || parsed[0].LastSummary != "worker-1-recovered" {
		t.Fatalf("unexpected JSON inspection: %+v", parsed)
	}

	// Verify `gopi agents` CLI entrypoint routing via RunExecutable.
	outFile, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()
	var stderrBuf bytes.Buffer
	if err := RunExecutable(ctx, "dura", []string{"agents", "--session", dbPath}, os.Stdin, outFile, &stderrBuf); err != nil {
		t.Fatalf("RunExecutable agents: %v (stderr=%s)", err, stderrBuf.String())
	}
	if _, err := outFile.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	rawOut, _ := io.ReadAll(outFile)
	if !strings.Contains(string(rawOut), "worker-1") || !strings.Contains(string(rawOut), "state=completed") {
		t.Fatalf("unexpected RunExecutable agents output:\n%s", string(rawOut))
	}
}
