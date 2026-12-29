package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type fakeChildSandboxRunner struct {
	mu     sync.Mutex
	cmds   []string
	closed atomic.Bool
}

func (r *fakeChildSandboxRunner) Kind() string { return "fake-sbx" }

func (r *fakeChildSandboxRunner) Run(_ context.Context, _, command string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	r.mu.Lock()
	r.cmds = append(r.cmds, command)
	r.mu.Unlock()
	return codingtools.CommandResult{Output: "ran: " + command, ExitCode: 0}, nil
}

func (r *fakeChildSandboxRunner) Close() error {
	r.closed.Store(true)
	return nil
}

func TestSandboxParentVsSubagentWriteLeasesAndBashEditSameTurnRetention(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(canonWork, "app.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")

	// Synchronization channels:
	// 1. Subagent runs `bash`, then pauses BEFORE running `edit` in the SAME turn.
	// 2. While paused after `bash`, parent tries to write to `app.txt` (wrapped via WrapParentTools)
	//    AND tries to spawn a second sandbox subagent on the same dir -> BOTH must fail with ErrWriteLeaseConflict!
	// 3. Release subagent to finish `edit` and complete turn -> lease released -> parent write succeeds!
	afterBashCh := make(chan struct{})
	allowEditCh := make(chan struct{})
	var closeAfterBash sync.Once

	childRunner := &fakeChildSandboxRunner{}

	var rootStep atomic.Int32
	var childStep atomic.Int32
	prov := providerFunc(func(callCtx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(callCtx)
		if id.AgentID == "sbx-worker" {
			switch childStep.Add(1) {
			case 1:
				return toolCallReply(makeToolBlock("b1", "bash", `{"command":"echo step1"}`)), nil
			case 2:
				// bash has finished; signal test to verify lease is STILL held before edit!
				closeAfterBash.Do(func() { close(afterBashCh) })
				<-allowEditCh
				return toolCallReply(makeToolBlock("e1", "edit", `{"path":"app.txt","edits":[{"oldText":"v1","newText":"v2"}]}`)), nil
			default:
				return stopTextReply("worker done"), nil
			}
		}
		switch rootStep.Add(1) {
		case 1:
			return toolCallReply(makeToolBlock("s1", "spawn_subagent", `{"id":"sbx-worker","prompt":"bash then edit","sandbox":"workspace-write","wait":false}`)), nil
		default:
			return stopTextReply("spawned"), nil
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentSandboxMode: "workspace-write",
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return childRunner, nil
		},
	})

	// Build parent sandbox tools with full WrapParentTools chain.
	parentPolicy := codingtools.DefaultSandboxPolicy(canonWork)
	parentBackend, err := codingtools.NewRestrictedHostBackendWithSandbox(canonWork, false, &fakeChildSandboxRunner{}, parentPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer parentBackend.Close()
	parentNames, _ := codingtools.ToolNames(codingtools.ModeExecute)
	parentBase, err := codingtools.NewWithBackend(parentBackend, parentNames)
	if err != nil {
		t.Fatal(err)
	}
	parentJournal, err := filejournal.Open(canonWork, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	parentBase = filejournal.Wrap(parentBase, parentJournal.Scoped(canonWork, parentBackend.ResolveAuthorizedWriteTarget))
	parentBase = WrapParentTools(parentBase, mgr, canonWork)

	var parentWriteTool agent.Tool
	for _, tl := range parentBase {
		if tl.Spec().Name == "edit" {
			parentWriteTool = tl
		}
	}
	if parentWriteTool == nil {
		t.Fatal("missing parent write tool")
	}

	rootTools := append(parentBase, mgr.Tools()...)
	rootSession, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    rootTools,
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer rootSession.Close()

	if err := rootSession.Prompt(ctx, "launch sandbox worker"); err != nil {
		t.Fatalf("root Prompt: %v", err)
	}

	// Wait until subagent has completed its `bash` call and is mid-turn before `edit`.
	select {
	case <-afterBashCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for sandbox subagent bash call")
	}

	// 1. Parent sandbox write targeting same directory MUST be rejected by WriteLeases!
	if _, err := parentWriteTool.Execute(ctx, json.RawMessage(`{"path":"app.txt","content":"parent-race"}`), nil); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("parent write while sandbox subagent holds turn lease after bash: got %v, want ErrWriteLeaseConflict", err)
	}

	// 2. Second sandbox subagent targeting same directory MUST also be rejected by WriteLeases!
	spawnTool := mgr.spawnTool(callerScope{})
	_, secondErr := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    999,
		Arguments: json.RawMessage(`{"id":"sbx-worker-2","prompt":"conflict","sandbox":"workspace-write","wait":false}`),
	})
	if !errors.Is(secondErr, ErrWriteLeaseConflict) {
		t.Fatalf("second sandbox subagent conflict: got %v, want ErrWriteLeaseConflict", secondErr)
	}

	// Release subagent to finish its `edit` and settle turn.
	close(allowEditCh)

	// Wait for subagent turn to settle.
	deadline := time.Now().Add(5 * time.Second)
	var snap AgentInspection
	for time.Now().Before(deadline) {
		list, err := mgr.Inspect(ctx, "sbx-worker")
		if err == nil && len(list) == 1 && !list[0].Running && list[0].LastStatus == "completed" {
			snap = list[0]
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if snap.ID != "sbx-worker" || snap.Running || snap.LastStatus != "completed" {
		list, err := mgr.Inspect(ctx, "sbx-worker")
		t.Fatalf("subagent did not settle cleanly: list=%+v err=%v", list, err)
	}

	// Verify child edit persisted and runner was closed.
	gotApp, _ := os.ReadFile(filepath.Join(canonWork, "app.txt"))
	if string(gotApp) != "v2\n" {
		t.Fatalf("app.txt = %q, want v2", gotApp)
	}
	if !childRunner.closed.Load() {
		t.Fatal("expected sandbox subagent runner to be closed after turn settlement")
	}

	// Now that turn lease is released, parent write succeeds!
	if _, err := parentWriteTool.Execute(ctx, json.RawMessage(`{"path":"after.txt","content":"parent-ok"}`), nil); err != nil {
		t.Fatalf("parent write after subagent settlement failed: %v", err)
	}
}

type capturePolicyHooks struct {
	mu      sync.Mutex
	seen    []string
	denyCmd string
}

func (h *capturePolicyHooks) SessionStart(context.Context, durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	return durablesession.SessionStartResult{}, nil
}
func (h *capturePolicyHooks) BeforePrompt(context.Context, durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	return durablesession.BeforePromptResult{}, nil
}
func (h *capturePolicyHooks) PreToolUse(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	h.mu.Lock()
	h.seen = append(h.seen, ev.ToolName)
	h.mu.Unlock()
	if h.denyCmd != "" && ev.ToolName == "bash" && strings.Contains(string(ev.Arguments), h.denyCmd) {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: "blocked by inherited policy"}, nil
	}
	return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
}
func (h *capturePolicyHooks) PostToolUse(context.Context, durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	return durablesession.PostToolUseResult{}, nil
}
func (h *capturePolicyHooks) TurnEnd(context.Context, durablesession.TurnEndEvent) error { return nil }
func (h *capturePolicyHooks) SubagentStop(context.Context, durablesession.SubagentStopEvent) error {
	return nil
}

func TestSandboxSubagentInheritsPreToolPolicyHooksAndProtectedPaths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(canonWork, ".env"), []byte("SECRET=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")

	hooks := &capturePolicyHooks{denyCmd: "rm -rf /"}
	var childToolErrs []string
	var childStep atomic.Int32
	var rootStep atomic.Int32
	prov := providerFunc(func(callCtx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(callCtx)
		if id.AgentID == "sbx-policy" {
			switch childStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("b1", "bash", `{"command":"rm -rf /"}`),
				), nil
			case 2:
				for _, m := range req.Messages {
					if m.Role == "tool" {
						for _, b := range m.Content {
							childToolErrs = append(childToolErrs, b.Text)
						}
					}
				}
				return toolCallReply(
					makeToolBlock("w1", "edit", `{"path":".env","content":"pwned"}`),
				), nil
			default:
				for _, m := range req.Messages {
					if m.Role == "tool" {
						for _, b := range m.Content {
							childToolErrs = append(childToolErrs, b.Text)
						}
					}
				}
				return stopTextReply("checked"), nil
			}
		}
		if rootStep.Add(1) == 1 {
			return toolCallReply(makeToolBlock("s1", "spawn_subagent", `{"id":"sbx-policy","prompt":"check policy","sandbox":"workspace-write","wait":true}`)), nil
		}
		return stopTextReply("done"), nil
	})

	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentSandboxMode: "workspace-write",
		Hooks:             hooks,
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &fakeChildSandboxRunner{}, nil
		},
	})
	rootSession, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer rootSession.Close()

	if err := rootSession.Prompt(ctx, "run policy child"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	hooks.mu.Lock()
	seen := append([]string(nil), hooks.seen...)
	hooks.mu.Unlock()
	if len(seen) < 2 {
		t.Fatalf("expected sandbox subagent to invoke inherited PreToolUse hooks, saw %v", seen)
	}
	joined := strings.Join(childToolErrs, "\n")
	if !strings.Contains(joined, "blocked by inherited policy") {
		t.Fatalf("expected inherited PreToolUse denial for bash, got:\n%s", joined)
	}
	inspected, err := mgr.Inspect(ctx, "sbx-policy")
	if err != nil || len(inspected) != 1 {
		t.Fatalf("Inspect sbx-policy: %+v, %v", inspected, err)
	}
	if !strings.Contains(joined, "denied by sandbox policy") && !strings.Contains(inspected[0].LastError, "denied by sandbox policy") {
		t.Fatalf("expected sandbox policy denial for .env write, toolErrs=%q lastError=%q", joined, inspected[0].LastError)
	}
	envAfter, _ := os.ReadFile(filepath.Join(canonWork, ".env"))
	if string(envAfter) != "SECRET=1\n" {
		t.Fatalf(".env was mutated: %q", envAfter)
	}
}
