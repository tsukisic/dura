package toolruntime

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/tui"
)

type stubApprovalPrompter struct {
	mu       sync.Mutex
	requests []ApprovalRequest
	handler  func(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error)
}

func (p *stubApprovalPrompter) RequestApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	fn := p.handler
	p.mu.Unlock()
	if fn == nil {
		return ApprovalRejectOnce, nil
	}
	return fn(ctx, req)
}

func (p *stubApprovalPrompter) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
}

func (p *stubApprovalPrompter) last() ApprovalRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests[len(p.requests)-1]
}

type fakeDeferredTool struct {
	targets map[string]struct {
		fullName string
		readOnly bool
	}
}

func (f fakeDeferredTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: mcpclient.DeferredToolCallName}
}

func (f fakeDeferredTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}

func (f fakeDeferredTool) ResolveDeferredTarget(args json.RawMessage) (string, bool, bool) {
	var in struct {
		Server string `json:"server"`
		Tool   string `json:"tool"`
	}
	if err := json.Unmarshal(args, &in); err != nil {
		return "", false, false
	}
	key := in.Server + "/" + in.Tool
	t, ok := f.targets[key]
	if !ok {
		return "", false, false
	}
	return t.fullName, t.readOnly, true
}

func TestApprovalMiddlewareDeferredMCPResolutionAndMemory(t *testing.T) {
	ctx := t.Context()
	state, err := NewApprovalState(policy.ApprovalExternal)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowAlways, nil
		},
	}
	deferred := fakeDeferredTool{
		targets: map[string]struct {
			fullName string
			readOnly bool
		}{
			"github/get_issue":    {fullName: "github__get_issue", readOnly: true},
			"github/create_issue": {fullName: "github__create_issue", readOnly: false},
			"github/delete_issue": {fullName: "github__delete_issue", readOnly: false},
		},
	}

	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
		LookupTool: func(name string) agent.Tool {
			if name == mcpclient.DeferredToolCallName {
				return deferred
			}
			return nil
		},
		SessionID: "sess-1",
	})
	if mw.PreToolFailPolicy() != durablesession.FailClosed {
		t.Fatalf("PreToolFailPolicy = %q, want fail_closed", mw.PreToolFailPolicy())
	}

	// 1. Trusted read-only deferred target bypasses approval prompt completely.
	res, err := mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"server":"github","tool":"get_issue","arguments":{}}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 0 {
		t.Fatalf("read-only deferred MCP: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// 2. Mutating deferred target prompts with inner fullName and remembers mcp:<fullName> (NOT mcp:mcp_tool_call).
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"server":"github","tool":"create_issue","arguments":{"title":"x"}}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 1 {
		t.Fatalf("first create_issue: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}
	req := prompter.last()
	if req.ToolName != "github__create_issue" || req.DisallowRemember || req.RememberLabel != "mcp:github__create_issue" {
		t.Fatalf("unexpected approval request: %+v", req)
	}
	if okA, okR := state.Lookup("mcp:mcp_tool_call"); okA || okR {
		t.Fatal("must never remember generic key mcp:mcp_tool_call")
	}

	// Second call to the same inner tool hits remembered allow without prompting.
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"server":"github","tool":"create_issue","arguments":{"title":"y"}}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 1 {
		t.Fatalf("second create_issue should use memory: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// A different deferred tool on the same server MUST still prompt!
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"server":"github","tool":"delete_issue","arguments":{"id":1}}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 2 {
		t.Fatalf("delete_issue must prompt separately: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}
	if prompter.last().ToolName != "github__delete_issue" {
		t.Fatalf("second prompt tool name = %q, want github__delete_issue", prompter.last().ToolName)
	}

	// 3. Unresolved deferred target fails closed without prompting or remembering.
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  mcpclient.DeferredToolCallName,
		Arguments: json.RawMessage(`{"server":"github","tool":"does_not_exist"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolDeny || prompter.count() != 2 {
		t.Fatalf("unresolved deferred target must fail closed: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}
}

func TestApprovalMiddlewareBashNeverRemembered(t *testing.T) {
	ctx := t.Context()
	state, err := NewApprovalState(policy.ApprovalAsk)
	if err != nil {
		t.Fatal(err)
	}
	// Even if a buggy/custom prompter returns allow_always, bash must NEVER be remembered.
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowAlways, nil
		},
	}
	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
	})

	for i := 1; i <= 2; i++ {
		res, err := mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
			ToolName:  "bash",
			Arguments: json.RawMessage(`{"command":"echo hi"}`),
		})
		if err != nil || res.Decision != durablesession.PreToolAllow {
			t.Fatalf("bash call %d: res=%+v err=%v", i, res, err)
		}
		if prompter.count() != i {
			t.Fatalf("bash call %d: prompt count = %d, want %d (bash must never be remembered)", i, prompter.count(), i)
		}
		if !prompter.last().DisallowRemember {
			t.Fatalf("bash call %d: expected DisallowRemember=true", i)
		}
	}
}

func TestApprovalMiddlewareFileParentDirMemoryAndModeClear(t *testing.T) {
	ctx := t.Context()
	workDir := t.TempDir()
	state, err := NewApprovalState(policy.ApprovalAsk)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowAlways, nil
		},
	}
	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
	})

	// 1. write in workDir/src/a.go -> remembers file:write:<workDir>/src
	res, err := mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"path":"src/a.go","content":"a"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 1 {
		t.Fatalf("write src/a.go: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}
	wantDir := filepath.Join(workDir, "src")
	if prompter.last().DisallowRemember || !strings.Contains(prompter.last().RememberLabel, wantDir) {
		t.Fatalf("unexpected write request metadata: %+v", prompter.last())
	}

	// 2. write in same parent dir workDir/src/b.go -> uses memory (no prompt).
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"path":"src/b.go","content":"b"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 1 {
		t.Fatalf("write src/b.go should hit memory: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// 3. write in different parent dir workDir/other/c.go -> prompts again.
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"path":"other/c.go","content":"c"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 2 {
		t.Fatalf("write other/c.go must prompt: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// 4. write with missing path -> DisallowRemember=true, never remembered.
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"content":"no path"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 3 || !prompter.last().DisallowRemember {
		t.Fatalf("write without path must be non-rememberable: res=%+v req=%+v", res, prompter.last())
	}

	// 5. Switching ApprovalMode clears memory.
	if err := state.SetMode(policy.ApprovalExternal); err != nil {
		t.Fatal(err)
	}
	if err := state.SetMode(policy.ApprovalAsk); err != nil {
		t.Fatal(err)
	}
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"path":"src/a.go","content":"again"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 4 {
		t.Fatalf("after ApprovalMode switch, write src/a.go must prompt again: prompts=%d", prompter.count())
	}

	// 6. ClearMemory (on SandboxMode switch) clears memory.
	state.ClearMemory()
	res, err = mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		CWD:       workDir,
		Arguments: json.RawMessage(`{"path":"src/a.go","content":"again2"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 5 {
		t.Fatalf("after ClearMemory, write src/a.go must prompt again: prompts=%d", prompter.count())
	}
}

func TestApprovalMiddlewareShellHookPriorityAndFailClosed(t *testing.T) {
	ctx := t.Context()
	state, err := NewApprovalState(policy.ApprovalAsk)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowOnce, nil
		},
	}

	// 1. Shell hook deny outranks user approval (prompter never called).
	mwDeny := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		Base: durablesession.HookFuncs{
			OnPreToolUse: func(context.Context, durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
				return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: "blocked by shell hook"}, nil
			},
		},
		State:    state,
		Prompter: prompter,
	})
	res, err := mwDeny.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		Arguments: json.RawMessage(`{"path":"a.txt"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolDeny || res.Reason != "blocked by shell hook" || prompter.count() != 0 {
		t.Fatalf("shell hook deny priority failed: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// 2. Argument validation runs before prompting.
	mwVal := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:    state,
		Prompter: prompter,
	})
	res, err = mwVal.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		Arguments: json.RawMessage(`{"path":123}`),
		ValidateArguments: func(json.RawMessage) error {
			return errors.New("path must be string")
		},
	})
	if err != nil || res.Decision != durablesession.PreToolDeny || !strings.Contains(res.Reason, "path must be string") || prompter.count() != 0 {
		t.Fatalf("validation must precede prompt: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}

	// 3. Nil prompter fails closed.
	mwNoUI := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:    state,
		Prompter: nil,
	})
	res, err = mwNoUI.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  "edit",
		Arguments: json.RawMessage(`{"path":"a.txt"}`),
	})
	if err != nil || res.Decision != durablesession.PreToolDeny {
		t.Fatalf("nil prompter must fail closed: res=%+v err=%v", res, err)
	}
}

func TestTUIApprovalPrompterOptionsAndCancel(t *testing.T) {
	ui := tui.NewUI()
	defer ui.Close()
	reqs := ui.Requests()
	prompter := NewTUIApprovalPrompter(ui)

	// 1. DisallowRemember == true renders exactly 2 options.
	var gotOpts []string
	go func() {
		call := <-reqs
		gotOpts = slices.Clone(call.Request.Options)
		ans := "Allow once"
		call.Respond(tui.UIResponse{Value: &ans})
	}()
	dec, err := prompter.RequestApproval(t.Context(), ApprovalRequest{
		ToolName:         "bash",
		Summary:          "rm -rf /tmp/foo",
		DisallowRemember: true,
	})
	if err != nil || dec != ApprovalAllowOnce {
		t.Fatalf("2-button allow: dec=%q err=%v", dec, err)
	}
	if !slices.Equal(gotOpts, []string{"Allow once", "Reject once"}) {
		t.Fatalf("2-button options = %v, want [Allow once Reject once]", gotOpts)
	}

	// 2. DisallowRemember == false renders 4 options with remember label.
	go func() {
		call := <-reqs
		gotOpts = slices.Clone(call.Request.Options)
		ans := call.Request.Options[1]
		call.Respond(tui.UIResponse{Value: &ans})
	}()
	dec, err = prompter.RequestApproval(t.Context(), ApprovalRequest{
		ToolName:         "github__create_issue",
		DisallowRemember: false,
		RememberLabel:    "mcp:github__create_issue",
	})
	if err != nil || dec != ApprovalAllowAlways {
		t.Fatalf("4-button allow_always: dec=%q err=%v", dec, err)
	}
	want4 := []string{
		"Allow once",
		"Always allow (mcp:github__create_issue)",
		"Reject once",
		"Always reject (mcp:github__create_issue)",
	}
	if !slices.Equal(gotOpts, want4) {
		t.Fatalf("4-button options = %v, want %v", gotOpts, want4)
	}

	// 3. Esc / cancel returns ApprovalCancelled (fail-closed).
	go func() {
		call := <-reqs
		call.Respond(tui.UIResponse{Cancelled: true})
	}()
	dec, err = prompter.RequestApproval(t.Context(), ApprovalRequest{ToolName: "bash", DisallowRemember: true})
	if err != nil || dec != ApprovalCancelled {
		t.Fatalf("cancelled dialog: dec=%q err=%v, want cancelled/nil", dec, err)
	}

	// 4. Canceled context fails closed immediately.
	cCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if dec, err := prompter.RequestApproval(cCtx, ApprovalRequest{ToolName: "bash", DisallowRemember: true}); err == nil || dec != ApprovalCancelled {
		t.Fatalf("canceled ctx: dec=%q err=%v, want cancelled/err", dec, err)
	}
}

type fakeDirectMCPTool struct {
	name     string
	server   string
	remote   string
	readOnly bool
}

func (f fakeDirectMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: f.name}
}

func (f fakeDirectMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}

func (f fakeDirectMCPTool) RemoteName() string { return f.remote }
func (f fakeDirectMCPTool) ServerName() string { return f.server }
func (f fakeDirectMCPTool) IsReadOnly() bool   { return f.readOnly }

func TestApprovalSummaryOnlyUnwrapsDeferredArguments(t *testing.T) {
	ctx := t.Context()
	state, err := NewApprovalState(policy.ApprovalExternal)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowOnce, nil
		},
	}
	directTool := fakeDirectMCPTool{name: "srv__run_job", server: "srv", remote: "run_job", readOnly: false}
	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
		LookupTool: func(name string) agent.Tool {
			if name == directTool.name {
				return directTool
			}
			return nil
		},
	})
	rawArgs := json.RawMessage(`{"target":"prod","arguments":["--force"]}`)
	res, err := mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
		ToolName:  directTool.name,
		Arguments: rawArgs,
	})
	if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != 1 {
		t.Fatalf("direct MCP call: res=%+v err=%v prompts=%d", res, err, prompter.count())
	}
	if !strings.Contains(prompter.last().Summary, `"target":"prod"`) {
		t.Fatalf("direct MCP summary dropped sibling fields: %q", prompter.last().Summary)
	}
}

func TestApprovalMiddlewareWritePathResolutionMatchesCodingtools(t *testing.T) {
	home := t.TempDir()
	workDir := t.TempDir()
	t.Setenv("HOME", home)
	ctx := t.Context()

	state, err := NewApprovalState(policy.ApprovalAsk)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{
		handler: func(_ context.Context, _ ApprovalRequest) (ApprovalDecision, error) {
			return ApprovalAllowAlways, nil
		},
	}
	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxDangerFullAccess },
	})

	cases := []struct {
		name             string
		rawPath          string
		cwd              string
		wantRememberable bool
		wantDir          string
	}{
		{
			name:             "tilde_expands_to_home",
			rawPath:          "~/config/file.txt",
			cwd:              workDir,
			wantRememberable: true,
			wantDir:          filepath.Join(home, "config"),
		},
		{
			name:             "at_prefix_with_tilde",
			rawPath:          "@~/config/other.txt",
			cwd:              workDir,
			wantRememberable: true,
			wantDir:          filepath.Join(home, "config"),
		},
		{
			name:             "at_prefix_relative",
			rawPath:          "@src/file.go",
			cwd:              workDir,
			wantRememberable: true,
			wantDir:          filepath.Join(workDir, "src"),
		},
		{
			name:             "unicode_nbsp_normalized",
			rawPath:          "my\u00a0dir/file.go",
			cwd:              workDir,
			wantRememberable: true,
			wantDir:          filepath.Join(workDir, "my dir"),
		},
		{
			name:             "leading_space_preserved",
			rawPath:          " leadingspace/file.go",
			cwd:              workDir,
			wantRememberable: true,
			wantDir:          filepath.Join(workDir, " leadingspace"),
		},
		{
			name:             "bare_at_not_rememberable",
			rawPath:          "@",
			cwd:              workDir,
			wantRememberable: false,
		},
		{
			name:             "relative_without_cwd_not_rememberable",
			rawPath:          "src/file.go",
			cwd:              "",
			wantRememberable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state.ClearMemory()
			before := prompter.count()
			rawArgs, err := json.Marshal(map[string]any{"path": tc.rawPath, "content": "x"})
			if err != nil {
				t.Fatal(err)
			}
			res, err := mw.PreToolUse(ctx, durablesession.PreToolUseEvent{
				ToolName:  "edit",
				CWD:       tc.cwd,
				Arguments: rawArgs,
			})
			if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != before+1 {
				t.Fatalf("PreToolUse(%q): res=%+v err=%v prompts=%d", tc.rawPath, res, err, prompter.count()-before)
			}
			req := prompter.last()
			if req.DisallowRemember == tc.wantRememberable {
				t.Fatalf("DisallowRemember = %v, want %v (req=%+v)", req.DisallowRemember, !tc.wantRememberable, req)
			}
			if tc.wantRememberable {
				wantLabel := "edit in " + tc.wantDir
				if req.RememberLabel != wantLabel {
					t.Fatalf("RememberLabel = %q, want %q", req.RememberLabel, wantLabel)
				}
				wantKey := string(policy.SandboxDangerFullAccess) + ":file:edit:" + tc.wantDir
				if approved, _ := state.Lookup(wantKey); !approved {
					t.Fatalf("expected remembered key %q to be stored", wantKey)
				}
				// Verify exact parity with codingtools.ResolvePath for the target directory.
				if gotExecDir := filepath.Dir(filepath.Clean(codingtools.ResolvePath(tc.cwd, tc.rawPath))); gotExecDir != tc.wantDir {
					t.Fatalf("codingtools.ResolvePath dir = %q, want %q", gotExecDir, tc.wantDir)
				}
			}
		})
	}
}

func TestApprovalMemorySeparatesSandboxLevels(t *testing.T) {
	cwd := t.TempDir()
	t.Setenv("HOME", t.TempDir())
	state, err := NewApprovalState(policy.ApprovalAsk)
	if err != nil {
		t.Fatal(err)
	}
	prompter := &stubApprovalPrompter{handler: func(context.Context, ApprovalRequest) (ApprovalDecision, error) { return ApprovalAllowAlways, nil }}
	parent := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State: state, Prompter: prompter, SessionID: "root",
		SandboxMode: func() policy.SandboxMode { return policy.SandboxDangerFullAccess },
	})
	child := parent.WithChildScope("child", "workspace-write", nil)
	ev := durablesession.PreToolUseEvent{ToolName: "edit", CWD: cwd, Arguments: json.RawMessage(`{"path":"note","content":"hello"}`)}
	for _, tc := range []struct {
		mw    durablesession.HookMiddleware
		count int
		id    string
	}{
		{child, 1, "child"},
		{child, 1, "child"},
		{parent, 2, "root"},
		{parent, 2, "root"},
	} {
		res, err := tc.mw.PreToolUse(t.Context(), ev)
		if err != nil || res.Decision != durablesession.PreToolAllow || prompter.count() != tc.count || prompter.last().SessionID != tc.id {
			t.Fatalf("scope %q: decision=%+v error=%v prompts=%d last=%+v", tc.id, res, err, prompter.count(), prompter.last())
		}
	}
	if err := state.SetMode(policy.ApprovalAuto); err != nil {
		t.Fatal(err)
	}
	badChild := parent.WithChildScope("child", "invalid", nil)
	res, err := badChild.PreToolUse(t.Context(), ev)
	if err != nil || res.Decision != durablesession.PreToolDeny {
		t.Fatalf("invalid scope: decision=%+v error=%v", res, err)
	}
}
