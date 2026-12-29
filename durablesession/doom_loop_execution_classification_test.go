package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

func TestDoomLoopIgnoresApprovalDenials(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "denied.sqlite")
	tool := &guardTool{name: "guard"}
	var modelCalls atomic.Int32
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		n := modelCalls.Add(1)
		if n <= 3 {
			return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":1}`), nil
		}
		return guardTextReply("done"), nil
	})
	hooks := HookFuncs{OnPreToolUse: func(context.Context, PreToolUseEvent) (PreToolUseResult, error) {
		return PreToolUseResult{Decision: PreToolDeny, Reason: "approval denied"}, nil
	}}
	session, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: provider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := session.Prompt(ctx, "try denied"); err != nil {
		t.Fatalf("three consecutive denials must not trip doom_loop: %v", err)
	}
	if got := tool.Calls(); got != 0 {
		t.Fatalf("denied tool executed %d times", got)
	}
	if got := modelCalls.Load(); got != 4 {
		t.Fatalf("model calls = %d, want 4", got)
	}
	progress, err := session.Progress(ctx)
	if err != nil || progress.RunFailure != nil {
		t.Fatalf("progress = %+v, err=%v", progress, err)
	}
}

func TestDoomLoopResetsAfterNonExecutionOutcome(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	t.Run("approval_denied_third_round", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mixed-denied.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		var evaluations atomic.Int32
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			if n <= 4 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":1}`), nil
			}
			return guardTextReply("done"), nil
		})
		hooks := HookFuncs{OnPreToolUse: func(context.Context, PreToolUseEvent) (PreToolUseResult, error) {
			if evaluations.Add(1) == 3 {
				return PreToolUseResult{Decision: PreToolDeny, Reason: "denied once"}, nil
			}
			return PreToolUseResult{Decision: PreToolAllow}, nil
		}}
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{Hooks: hooks})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if err := session.Prompt(ctx, "two fails then deny then fail"); err != nil {
			t.Fatalf("denial must reset the failure streak: %v", err)
		}
		if got := tool.Calls(); got != 3 {
			t.Fatalf("real tool executions = %d, want 3", got)
		}
		if got := modelCalls.Load(); got != 5 {
			t.Fatalf("model calls = %d, want 5", got)
		}
	})

	t.Run("canceled_third_round", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mixed-canceled.sqlite")
		var calls atomic.Int32
		tool := durabletool.ToolRegistration{
			Definition: agent.ToolSpec{Name: "guard"},
			Replay:     durable.ReplaySafe,
			Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
				n := calls.Add(1)
				if n == 3 {
					return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"resume"}}}, nil
				}
				return durabletool.ToolExecution{}, errors.New("boom")
			},
		}
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			if n <= 4 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":1}`), nil
			}
			return guardTextReply("done"), nil
		})
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if err := session.Prompt(ctx, "two fails then cancel then fail"); !errors.Is(err, durabletool.ErrSessionParked) {
			t.Fatalf("Prompt = %v, want parked", err)
		}
		tasks, err := session.Tasks(ctx)
		if err != nil || len(tasks.Tasks) != 1 {
			t.Fatalf("tasks = %+v, err=%v", tasks, err)
		}
		if err := session.CancelTool(ctx, durable.TaskID(tasks.Tasks[0].TaskID)); err != nil {
			t.Fatalf("CancelTool: %v", err)
		}
		if err := session.Resume(ctx); err != nil {
			t.Fatalf("canceled round must reset the failure streak: %v", err)
		}
		if got := modelCalls.Load(); got != 5 {
			t.Fatalf("model calls = %d, want 5", got)
		}
		progress, err := session.Progress(ctx)
		if err != nil || progress.RunFailure != nil {
			t.Fatalf("progress = %+v, err=%v", progress, err)
		}
	})

	t.Run("skipped_third_round", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mixed-skipped.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		var session *Session
		var evaluations atomic.Int32
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			if n <= 4 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":1}`), nil
			}
			return guardTextReply("done"), nil
		})
		hooks := HookFuncs{OnPreToolUse: func(ctx context.Context, ev PreToolUseEvent) (PreToolUseResult, error) {
			if evaluations.Add(1) == 3 {
				if err := session.CancelTool(ctx, ev.TaskID); err != nil {
					return PreToolUseResult{}, err
				}
			}
			return PreToolUseResult{Decision: PreToolAllow}, nil
		}}
		var err error
		session, err = OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{Hooks: hooks})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if err := session.Prompt(ctx, "two fails then skip then fail"); err != nil {
			t.Fatalf("skipped round must reset the failure streak: %v", err)
		}
		if got := tool.Calls(); got != 3 {
			t.Fatalf("real tool executions = %d, want 3", got)
		}
		if got := modelCalls.Load(); got != 5 {
			t.Fatalf("model calls = %d, want 5", got)
		}
	})
}

func TestDoomLoopRealIsErrorResultsStillTrip(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "real-error.sqlite")
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "guard"},
		Replay:     durable.ReplaySafe,
		Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output: []agent.Block{{Type: "text", Text: "real failure"}}, IsError: true,
			}}, nil
		},
	}
	var modelCalls atomic.Int32
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		n := modelCalls.Add(1)
		return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":1}`), nil
	})
	session, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: provider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	var failure *RunFailure
	if err := session.Prompt(ctx, "loop"); !errors.As(err, &failure) || failure.Code != "doom_loop" {
		t.Fatalf("Prompt = %v, want doom_loop", err)
	}
	if got := modelCalls.Load(); got != 3 {
		t.Fatalf("model calls = %d, want 3", got)
	}
}

type doomCrashTool struct {
	attempts string
}

func (t *doomCrashTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: "guard", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (t *doomCrashTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }
func (t *doomCrashTool) DurableToolVersion() string         { return "v1" }
func (t *doomCrashTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	data, _ := os.ReadFile(t.attempts)
	count := strings.Count(string(data), "\n") + 1
	file, err := os.OpenFile(t.attempts, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	_, writeErr := fmt.Fprintf(file, "%d\n", count)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return nil, err
	}
	if count == 3 && os.Getenv("DURA_DOOM_CRASH_CHILD") == "1" {
		os.Exit(doomCrashExitCode)
	}
	return nil, errors.New("boom")
}

const doomCrashExitCode = 87

func doomInterruptProvider() agent.Provider {
	return terminalRecoveryProvider(func(_ context.Context, req agent.Request) (agent.Reply, error) {
		toolResults := 0
		for _, msg := range req.Messages {
			if msg.Role == "tool" {
				toolResults++
			}
		}
		switch {
		case toolResults < 3:
			return guardToolReply(fmt.Sprintf("call-%d", toolResults+1), "guard", `{"same":1}`), nil
		case toolResults == 3:
			return guardToolReply("call-4", "guard", `{"same":1}`), nil
		default:
			return guardTextReply("done"), nil
		}
	})
}

func TestDoomLoopInterruptHelper(t *testing.T) {
	if os.Getenv("DURA_DOOM_CRASH_CHILD") != "1" {
		t.Skip("subprocess helper")
	}
	dir := os.Getenv("DURA_DOOM_INTERRUPT_DIR")
	path := filepath.Join(dir, "session.sqlite")
	cfg := sdk.Config{Provider: doomInterruptProvider(), Model: "test", Tools: []agent.Tool{&doomCrashTool{attempts: filepath.Join(dir, "attempts.log")}}}
	session, err := OpenWithOptions(t.Context(), path, cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	t.Fatalf("crash helper returned from Prompt: %v", session.Prompt(t.Context(), "loop"))
}

func TestDoomLoopInterruptedRecoveryResetsStreak(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "session.sqlite")
	attempts := filepath.Join(dir, "attempts.log")
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDoomLoopInterruptHelper$")
	command.Env = append(os.Environ(),
		"DURA_DOOM_CRASH_CHILD=1",
		"DURA_DOOM_INTERRUPT_DIR="+dir,
	)
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != doomCrashExitCode {
		t.Fatalf("crash helper = %v\n%s", err, output)
	}
	data, err := os.ReadFile(attempts)
	if err != nil || strings.Count(string(data), "\n") != 3 {
		t.Fatalf("attempts after crash = %q, err=%v", string(data), err)
	}
	cfg := sdk.Config{Provider: doomInterruptProvider(), Model: "test", Tools: []agent.Tool{&doomCrashTool{attempts: attempts}}}
	reopened, err := OpenWithOptions(ctx, path, cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Resume(ctx); err != nil {
		t.Fatalf("interrupted receipt must reset the failure streak: %v", err)
	}
	progress, err := reopened.Progress(ctx)
	if err != nil || progress.RunFailure != nil {
		t.Fatalf("progress = %+v, err=%v", progress, err)
	}
	data, err = os.ReadFile(attempts)
	if err != nil || strings.Count(string(data), "\n") != 4 {
		t.Fatalf("attempts after resume = %q, err=%v", string(data), err)
	}
	foundDone := false
	for _, msg := range reopened.Messages() {
		for _, blk := range msg.Content {
			if strings.Contains(blk.Text, "done") {
				foundDone = true
			}
		}
	}
	if !foundDone {
		t.Fatalf("resumed session did not finish: %+v", reopened.Messages())
	}
}

func TestDoomLoopHandoffKeepsMemoryAndSQLiteProjectionConsistent(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "handoff-doom.sqlite")
	summary := "handoff summary"
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "handoff"},
		Replay:     durable.ReplaySafe,
		Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output:  []agent.Block{{Type: "text", Text: "handoff failed"}},
				IsError: true,
				Control: durabletool.ToolControl{Handoff: &summary},
			}}, nil
		},
	}
	var modelCalls atomic.Int32
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		n := modelCalls.Add(1)
		return guardToolReply(fmt.Sprintf("call-%d", n), "handoff", `{}`), nil
	})
	cfg := sdk.Config{Provider: provider, Model: "test", Tools: []agent.Tool{tool}}
	session, err := OpenWithOptions(ctx, path, cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	var failure *RunFailure
	if err := session.Prompt(ctx, "handoff loop"); !errors.As(err, &failure) || failure.Code != "doom_loop" {
		t.Fatalf("Prompt = %v, want doom_loop", err)
	}
	beforeEntries := session.Entries()
	beforeHead := session.Head()
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithOptions(ctx, path, cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	afterEntries := reopened.Entries()
	afterHead := reopened.Head()
	beforeJSON, err := json.Marshal(beforeEntries)
	if err != nil {
		t.Fatal(err)
	}
	afterJSON, err := json.Marshal(afterEntries)
	if err != nil {
		t.Fatal(err)
	}
	if beforeHead != afterHead || string(beforeJSON) != string(afterJSON) {
		t.Fatalf("handoff projection diverged: memory head=%q entries=%d, reopened head=%q entries=%d\nbefore=%s\nafter=%s",
			beforeHead, len(beforeEntries), afterHead, len(afterEntries), beforeJSON, afterJSON)
	}
}
