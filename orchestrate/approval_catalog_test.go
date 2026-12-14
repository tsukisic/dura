package orchestrate_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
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
				Arguments: json.RawMessage(`{"id":"exp-1","mode":"explorer","prompt":"run-child-query","wait":true}`),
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

	// 2. Run a real explorer subagent through TreeManager. The child receives a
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
		ParentMode:        string(policy.SandboxWorkspaceWrite),
		ParentSandboxMode: string(policy.SandboxWorkspaceWrite),
		EnableV3Roles:     true,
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
