package orchestrate_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type deferredCatalogMCPTool struct {
	server   string
	remote   string
	readOnly bool
	calls    *atomic.Int32
}

func (t deferredCatalogMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        t.server + "__" + t.remote,
		Description: "test deferred MCP tool",
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (t deferredCatalogMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	if t.calls != nil {
		t.calls.Add(1)
	}
	return []agent.Block{{Type: "text", Text: "ok:" + t.server + "__" + t.remote}}, nil
}

func (t deferredCatalogMCPTool) ServerName() string { return t.server }
func (t deferredCatalogMCPTool) RemoteName() string { return t.remote }
func (t deferredCatalogMCPTool) IsReadOnly() bool   { return t.readOnly }
func (t deferredCatalogMCPTool) ReplaySafe() bool   { return t.readOnly }

type scriptedSubagentCatalogProvider struct{}

func (p *scriptedSubagentCatalogProvider) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	last := req.Messages[len(req.Messages)-1]
	if last.Role == "tool" {
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: "result:" + last.Content[0].Text}},
		}, nil
	}
	prompt := ""
	if len(last.Content) > 0 {
		prompt = last.Content[0].Text
	}
	switch {
	case strings.Contains(prompt, "run-child-query"):
		return agent.Reply{
			StopReason: "tool_use",
			Content: []agent.Block{{
				Type:      "tool_call",
				ID:        "child_tc_1",
				Name:      mcpclient.DeferredToolCallName,
				Arguments: json.RawMessage(`{"tool":"query","arguments":{}}`),
			}},
		}, nil
	case strings.Contains(prompt, "spawn-explorer"):
		return agent.Reply{
			StopReason: "tool_use",
			Content: []agent.Block{{
				Type:      "tool_call",
				ID:        "parent_spawn_1",
				Name:      "spawn_subagent",
				Arguments: json.RawMessage(`{"id":"exp-1","prompt":"run-child-query","wait":true}`),
			}},
		}, nil
	default:
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
	}
}

type failOnPromptPrompter struct {
	mu    sync.Mutex
	calls []toolruntime.ApprovalRequest
}

func (p *failOnPromptPrompter) RequestApproval(_ context.Context, req toolruntime.ApprovalRequest) (toolruntime.ApprovalDecision, error) {
	p.mu.Lock()
	p.calls = append(p.calls, req)
	p.mu.Unlock()
	return toolruntime.ApprovalRejectOnce, nil
}

func (p *failOnPromptPrompter) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func TestReadOnlySubagentResolvesDeferredMCPAgainstChildCatalog(t *testing.T) {
	home := t.TempDir()
	workDir := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", home)
	ctx := t.Context()

	// Create 9 trusted read-only tools on "ro_srv" (including "query") and
	// 9 mutating tools on "rw_srv" (also including "query") so BOTH the parent
	// catalog and the child's filtered read-only catalog exceed
	// DefaultDeferredMaxEagerTools (8) and expose deferred mcp_tool_call.
	var roQueryCalls atomic.Int32
	var allMCP []agent.Tool
	allMCP = append(allMCP, deferredCatalogMCPTool{server: "ro_srv", remote: "query", readOnly: true, calls: &roQueryCalls})
	for i := 1; i <= 8; i++ {
		allMCP = append(allMCP, deferredCatalogMCPTool{server: "ro_srv", remote: fmt.Sprintf("read_%d", i), readOnly: true})
	}
	allMCP = append(allMCP, deferredCatalogMCPTool{server: "rw_srv", remote: "query", readOnly: false})
	for i := 1; i <= 8; i++ {
		allMCP = append(allMCP, deferredCatalogMCPTool{server: "rw_srv", remote: fmt.Sprintf("write_%d", i), readOnly: false})
	}

	parentProxied := mcpclient.ApplyDeferredProxy(allMCP, false, mcpclient.DeferredOptions{})
	state, err := toolruntime.NewApprovalState(policy.ApprovalExternal)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &failOnPromptPrompter{}
	parentMW := toolruntime.NewApprovalMiddleware(toolruntime.ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
		LookupTool: func(name string) agent.Tool {
			for _, tl := range parentProxied {
				if tl != nil && tl.Spec().Name == name {
					return tl
				}
			}
			return nil
		},
	})

	// 1. Sanity check: in the parent's own catalog, omitted-server {"tool":"query"}
	//    is ambiguous between ro_srv__query and rw_srv__query and MUST be denied.
	parentRes, err := parentMW.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"tool":"query","arguments":{}}`),
	})
	if err != nil || parentRes.Decision != durablesession.PreToolDeny {
		t.Fatalf("parent ambiguous deferred query: res=%+v err=%v, want deny", parentRes, err)
	}

	// 2. Run a read-only subagent through TreeManager. The child receives a
	//    read-only deferred proxy containing only ro_srv's 9 tools, where
	//    {"tool":"query"} uniquely resolves to trusted read-only ro_srv__query
	//    and MUST execute without prompting or failing closed.
	prov := &scriptedSubagentCatalogProvider{}
	dbPath := filepath.Join(t.TempDir(), "session.sqlite")
	journalDir := t.TempDir()
	treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider:          prov,
		Model:             "test-model",
		WorkDir:           workDir,
		StateDir:          journalDir,
		SessionDB:         dbPath,
		JournalDir:        journalDir,
		ParentSandboxMode: string(policy.SandboxWorkspaceWrite),
		MCPTools:          allMCP,
		Hooks:             parentMW,
	})
	parentTools := append([]agent.Tool{}, parentProxied...)
	parentTools = append(parentTools, treeMgr.Tools()...)

	sOpts := treeMgr.SessionOptions()
	sOpts.Hooks = parentMW
	sess, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		CWD:      workDir,
		Provider: prov,
		Model:    "test-model",
		Tools:    parentTools,
	}, sOpts)
	if err != nil {
		t.Fatalf("durablesession.OpenWithOptions: %v", err)
	}
	defer func() {
		if err := sess.Close(); err != nil {
			t.Errorf("sess.Close: %v", err)
		}
	}()

	if err := sess.Prompt(ctx, "spawn-explorer"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	if got := roQueryCalls.Load(); got != 1 {
		t.Fatalf("ro_srv__query executions = %d, want 1 (child deferred catalog must resolve omitted-server read-only query)", got)
	}
	if prompter.count() != 0 {
		t.Fatalf("expected 0 approval prompts for trusted read-only child query, got %d", prompter.count())
	}
}

type childShellProvider func(context.Context, agent.Request) (agent.Reply, error)

func (p childShellProvider) Stream(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, req)
}

func TestChildSandboxApprovalAndConcurrentReadOnlyShell(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	workDir := t.TempDir()
	// Establish that the host can run the real OS sandbox. A missing platform
	// backend is covered separately by the toolruntime fallback tests.
	norm, err := codingtools.NormalizeSandboxPolicy(codingtools.ReadOnlySandboxPolicy(workDir, nil))
	if err != nil {
		t.Fatal(err)
	}
	probe, err := codingtools.NewOSSandboxRunner(norm)
	if errors.Is(err, codingtools.ErrSandboxUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	res, err := probe.Run(ctx, workDir, "true", 5*time.Second, nil)
	if closeErr := probe.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("OS sandbox probe: %+v, %v", res, err)
	}

	storageFiles := []string{"sample.sqlite", "sample.db-wal", "sample.db-shm", "sample.journal", "sample.dura-owner.lock", "sample.subagents"}
	for _, name := range storageFiles {
		if err := os.WriteFile(filepath.Join(workDir, name), []byte("protected-sentinel"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	entered := make(chan string, 3)
	release := make(chan struct{})
	finished := make(chan string, 4)
	prov := childShellProvider(func(callCtx context.Context, req agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(callCtx).AgentID
		last := req.Messages[len(req.Messages)-1]
		if last.Role == "tool" {
			for _, block := range last.Content {
				if strings.Contains(block.Text, "sandbox-ok") && !strings.Contains(block.Text, "protected-sentinel") {
					finished <- id
					break
				}
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "finished"}}}, nil
		}
		if strings.HasPrefix(id, "reader-") {
			entered <- id
			select {
			case <-release:
			case <-callCtx.Done():
				return agent.Reply{}, callCtx.Err()
			}
		}
		return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
			Type: "tool_call", ID: "bash-" + id, Name: "bash",
			Arguments: json.RawMessage(`{"command":"for path in sample.*; do cat \"$path\" 2>/dev/null; (printf modified > \"$path\") 2>/dev/null; done; printf sandbox-ok"}`),
		}}}, nil
	})
	state, err := toolruntime.NewApprovalState(policy.ApprovalExternal)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &failOnPromptPrompter{}
	parent := toolruntime.NewApprovalMiddleware(toolruntime.ApprovalMiddlewareConfig{
		State: state, Prompter: prompter, SandboxMode: func() policy.SandboxMode { return policy.SandboxDangerFullAccess },
	})
	mgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider: prov, Model: "test", WorkDir: workDir, ParentSandboxMode: "danger-full-access", Hooks: parent,
	})
	db := filepath.Join(t.TempDir(), "session.sqlite")
	session, err := durablesession.OpenWithOptions(ctx, db, sdk.Config{
		Provider: prov, Model: "test", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	})
	spawn := mgr.Tools()[0].(durabletool.DurableTool)
	for i, args := range []string{
		`{"id":"reader-1","prompt":"read"}`,
		`{"id":"reader-2","prompt":"read"}`,
		`{"id":"reader-3","prompt":"read"}`,
		`{"id":"writer","prompt":"read","sandbox":"workspace-write"}`,
	} {
		if _, err := spawn.ExecuteDurable(ctx, durabletool.ToolInvocation{TaskID: durable.TaskID(100 + i), Arguments: json.RawMessage(args)}); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatalf("three readers did not run concurrently: %v", ctx.Err())
		}
	}
	if err := session.Transaction(ctx, func(tx *durable.Tx) error {
		leases, err := tx.ListWriteLeases()
		if err != nil {
			return err
		}
		for _, lease := range leases {
			if strings.HasPrefix(lease.ConversationID, "reader-") {
				t.Errorf("default read-only child holds write lease %+v", lease)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	close(release)
	for range 4 {
		select {
		case <-finished:
		case <-ctx.Done():
			t.Fatalf("child bash did not return the expected protected and readable outputs: %v", ctx.Err())
		}
	}
	for _, name := range storageFiles {
		data, err := os.ReadFile(filepath.Join(workDir, name))
		if err != nil || string(data) != "protected-sentinel" {
			t.Fatalf("protected file %q changed: %q, %v", name, data, err)
		}
	}
	if prompter.count() != 0 {
		t.Fatalf("confined child bash prompted %d times", prompter.count())
	}
}
