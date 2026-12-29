package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

type guardTool struct {
	name string
	run  func(ctx context.Context, args json.RawMessage) ([]agent.Block, error)

	mu    sync.Mutex
	calls []json.RawMessage
}

func (t *guardTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name: t.name, Description: "runtime guard test tool",
		Parameters: json.RawMessage(`{"type":"object"}`),
	}
}

func (t *guardTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }
func (t *guardTool) DurableToolVersion() string         { return "1" }

func (t *guardTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	t.mu.Lock()
	t.calls = append(t.calls, append(json.RawMessage(nil), args...))
	run := t.run
	t.mu.Unlock()
	if run != nil {
		return run(ctx, args)
	}
	return []agent.Block{{Type: "text", Text: "ok"}}, nil
}

func (t *guardTool) Calls() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.calls)
}

func (t *guardTool) CallArgs() []json.RawMessage {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]json.RawMessage, len(t.calls))
	for i, raw := range t.calls {
		out[i] = append(json.RawMessage(nil), raw...)
	}
	return out
}

func guardToolReply(id, name, args string) agent.Reply {
	return agent.Reply{
		Content: []agent.Block{{
			Type: "tool_call", ID: id, Name: name, Arguments: json.RawMessage(args),
		}},
		StopReason: "tool_use",
	}
}

func guardTextReply(text string) agent.Reply {
	return agent.Reply{
		Content:    []agent.Block{{Type: "text", Text: text}},
		StopReason: "stop",
	}
}

func TestRuntimeGuardOptionDefaults(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		return guardTextReply("unused"), nil
	})
	config := sdk.Config{Provider: provider, Model: "test"}

	open := func(t *testing.T, name string, opts Options) *Session {
		t.Helper()
		path := filepath.Join(t.TempDir(), name+".sqlite")
		if opts.ChildResolver == nil {
			opts.ChildResolver = func(context.Context, *Session, string) (ChildSpec, error) {
				return ChildSpec{}, errors.New("unexpected child")
			}
		}
		session, err := OpenWithOptions(ctx, path, config, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		})
		return session
	}

	defaults := open(t, "defaults", Options{})
	if defaults.maxTurns != DefaultRootMaxTurns || defaults.doomLoopThreshold != DefaultDoomLoopThreshold {
		t.Fatalf("default guards = maxTurns %d / doomLoop %d, want %d / %d",
			defaults.maxTurns, defaults.doomLoopThreshold, DefaultRootMaxTurns, DefaultDoomLoopThreshold)
	}
	explicit := open(t, "explicit", Options{MaxTurns: 7, DoomLoopThreshold: 5})
	if explicit.maxTurns != 7 || explicit.doomLoopThreshold != 5 {
		t.Fatalf("explicit guards = maxTurns %d / doomLoop %d", explicit.maxTurns, explicit.doomLoopThreshold)
	}
	disabled := open(t, "disabled", Options{MaxTurns: -1, DoomLoopThreshold: -1})
	if disabled.maxTurns != -1 || disabled.doomLoopThreshold != -1 {
		t.Fatalf("disabled guards = maxTurns %d / doomLoop %d", disabled.maxTurns, disabled.doomLoopThreshold)
	}

	resolver := func(context.Context, *Session, string) (ChildSpec, error) {
		return ChildSpec{
			Config:   sdk.Config{Provider: provider, Model: "test"},
			MaxTurns: 2,
		}, nil
	}
	parent := open(t, "child-default", Options{ChildResolver: resolver})
	child, err := parent.resolveSession(ctx, "child-default")
	if err != nil {
		t.Fatal(err)
	}
	if child.doomLoopThreshold != DefaultDoomLoopThreshold || child.maxTurns != 2 {
		t.Fatalf("child guards = maxTurns %d / doomLoop %d", child.maxTurns, child.doomLoopThreshold)
	}

	explicitResolver := func(context.Context, *Session, string) (ChildSpec, error) {
		return ChildSpec{
			Config:            sdk.Config{Provider: provider, Model: "test"},
			MaxTurns:          2,
			DoomLoopThreshold: 5,
		}, nil
	}
	parent2 := open(t, "child-explicit", Options{ChildResolver: explicitResolver})
	child2, err := parent2.resolveSession(ctx, "child-explicit")
	if err != nil {
		t.Fatal(err)
	}
	if child2.doomLoopThreshold != 5 {
		t.Fatalf("explicit child doomLoopThreshold = %d, want 5", child2.doomLoopThreshold)
	}
}

func TestRootMaxTurnsPersistsRunFailure(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	tool := &guardTool{name: "guard"}
	var modelCalls atomic.Int32
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		n := modelCalls.Add(1)
		return guardToolReply(fmt.Sprintf("call-%d", n), "guard", fmt.Sprintf(`{"step":1,"call":%d}`, n)), nil
	})
	session, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: provider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{MaxTurns: 2})
	if err != nil {
		t.Fatal(err)
	}

	var failure *RunFailure
	if err := session.Prompt(ctx, "keep going"); !errors.As(err, &failure) {
		t.Fatalf("Prompt = %v, want *RunFailure", err)
	}
	if failure.Code != "max_turns_exceeded" || failure.Category != "guard" || failure.Recoverable ||
		!strings.Contains(failure.Message, "maxTurns (2)") || !strings.Contains(failure.Message, "root task") {
		t.Fatalf("failure = %+v", failure)
	}
	if got := modelCalls.Load(); got != 2 {
		t.Fatalf("model calls = %d, want 2", got)
	}
	if got := tool.Calls(); got != 2 {
		t.Fatalf("tool calls = %d, want 2", got)
	}
	progress, err := session.Progress(ctx)
	if err != nil || progress.RunFailure == nil || progress.RunFailure.Code != "max_turns_exceeded" {
		t.Fatalf("progress = %+v, err = %v", progress, err)
	}
	status, err := session.SessionStatus(ctx)
	if err != nil || status.HasPending || status.Progress == nil || status.Progress.RunFailure == nil ||
		status.Progress.RunFailure.Code != "max_turns_exceeded" {
		t.Fatalf("status = %+v, err = %v", status, err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: provider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{MaxTurns: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	}()
	progress, err = reopened.Progress(ctx)
	if err != nil || progress.RunFailure == nil || progress.RunFailure.Code != "max_turns_exceeded" ||
		progress.RunFailure.Category != "guard" || progress.RunFailure.Recoverable {
		t.Fatalf("reopened progress = %+v, err = %v", progress, err)
	}
}

func TestRootMaxTurnsCountSurvivesReopen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	tool := &guardTool{name: "guard"}
	entered := make(chan struct{})
	var firstCalls atomic.Int32
	firstProvider := terminalRecoveryProvider(func(pctx context.Context, _ agent.Request) (agent.Reply, error) {
		n := firstCalls.Add(1)
		if n == 1 {
			return guardToolReply("call-1", "guard", `{"step":1}`), nil
		}
		if n == 2 {
			close(entered)
		}
		<-pctx.Done()
		return agent.Reply{}, pctx.Err()
	})
	first, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: firstProvider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{MaxTurns: 2})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- first.Prompt(ctx, "keep going") }()
	<-entered
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	<-done

	var remainingCalls atomic.Int32
	secondProvider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		n := remainingCalls.Add(1)
		return guardToolReply(fmt.Sprintf("call-after-%d", n), "guard", `{"step":1}`), nil
	})
	second, err := OpenWithOptions(ctx, path, sdk.Config{
		Provider: secondProvider, Model: "test", Tools: []agent.Tool{tool},
	}, Options{MaxTurns: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := second.Close(); err != nil {
			t.Error(err)
		}
	}()
	var failure *RunFailure
	if err := second.Resume(ctx); !errors.As(err, &failure) || failure.Code != "max_turns_exceeded" {
		t.Fatalf("Resume = %v, want max_turns_exceeded", err)
	}
	if got := remainingCalls.Load(); got != 1 {
		t.Fatalf("model calls after reopen = %d, want 1 (turn 2 only)", got)
	}
	if got := tool.Calls(); got != 2 {
		t.Fatalf("tool calls across reopen = %d, want 2", got)
	}
	state, err := second.readTaskState(ctx)
	if err != nil || state.TurnCount != 0 { // settlement resets idle projection
		t.Fatalf("settled state = %+v, err = %v", state, err)
	}
}

func TestDoomLoopCircuitBreaker(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	t.Run("three_identical_failures_trip", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "doom.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"b":2,"a":1}`), nil
		})
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		}()
		var failure *RunFailure
		if err := session.Prompt(ctx, "retry forever"); !errors.As(err, &failure) {
			t.Fatalf("Prompt = %v, want *RunFailure", err)
		}
		if failure.Code != "doom_loop" || failure.Category != "guard" || failure.Recoverable ||
			!strings.Contains(failure.Message, "3 consecutive") {
			t.Fatalf("failure = %+v", failure)
		}
		if got := modelCalls.Load(); got != 3 {
			t.Fatalf("model calls = %d, want 3", got)
		}
		if got := tool.Calls(); got != 3 {
			t.Fatalf("tool calls = %d, want 3", got)
		}
		progress, err := session.Progress(ctx)
		if err != nil || progress.RunFailure == nil || progress.RunFailure.Code != "doom_loop" ||
			progress.RunFailure.Category != "guard" || progress.RunFailure.Recoverable {
			t.Fatalf("progress = %+v, err = %v", progress, err)
		}
	})

	t.Run("changed_arguments_reset_streak", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "changed.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		args := []string{`{"x":1}`, `{"x":2}`, `{"x":1}`, `{"x":2}`}
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := int(modelCalls.Add(1))
			if n <= len(args) {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", args[n-1]), nil
			}
			return guardTextReply("done"), nil
		})
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := session.Prompt(ctx, "vary args"); err != nil {
			t.Fatalf("Prompt = %v", err)
		}
		if got := tool.Calls(); got != len(args) {
			t.Fatalf("tool calls = %d, want %d", got, len(args))
		}
		progress, err := session.Progress(ctx)
		if err != nil || progress.RunFailure != nil {
			t.Fatalf("progress = %+v, err = %v", progress, err)
		}
	})

	t.Run("success_resets_streak", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "success.sqlite")
		var executions atomic.Int32
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			n := executions.Add(1)
			if n == 3 {
				return []agent.Block{{Type: "text", Text: "ok"}}, nil
			}
			return nil, errors.New("boom")
		}}
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			if n <= 5 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":true}`), nil
			}
			return guardTextReply("done"), nil
		})
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := session.Prompt(ctx, "fail fail ok fail fail done"); err != nil {
			t.Fatalf("Prompt = %v", err)
		}
		if got := executions.Load(); got != 5 {
			t.Fatalf("tool executions = %d, want 5", got)
		}
		progress, err := session.Progress(ctx)
		if err != nil || progress.RunFailure != nil {
			t.Fatalf("progress = %+v, err = %v", progress, err)
		}
	})

	t.Run("disabled_threshold_allows_repeated_failures", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "disabled.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		var modelCalls atomic.Int32
		provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := modelCalls.Add(1)
			if n <= 4 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"same":true}`), nil
			}
			return guardTextReply("done"), nil
		})
		session, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: provider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{DoomLoopThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := session.Prompt(ctx, "disabled guard"); err != nil {
			t.Fatalf("Prompt = %v", err)
		}
		if got := tool.Calls(); got != 4 {
			t.Fatalf("tool calls = %d, want 4", got)
		}
	})

	t.Run("streak_survives_reopen", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "reopen-doom.sqlite")
		tool := &guardTool{name: "guard", run: func(context.Context, json.RawMessage) ([]agent.Block, error) {
			return nil, errors.New("boom")
		}}
		entered := make(chan struct{})
		var firstCalls atomic.Int32
		firstProvider := terminalRecoveryProvider(func(pctx context.Context, _ agent.Request) (agent.Reply, error) {
			n := firstCalls.Add(1)
			if n <= 2 {
				return guardToolReply(fmt.Sprintf("call-%d", n), "guard", `{"loop":1}`), nil
			}
			if n == 3 {
				close(entered)
			}
			<-pctx.Done()
			return agent.Reply{}, pctx.Err()
		})
		first, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: firstProvider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- first.Prompt(ctx, "loop") }()
		<-entered
		state, err := first.readTaskState(ctx)
		if err != nil || state.ConsecutiveToolFailures != 2 || state.LastFailedToolSig == "" {
			t.Fatalf("persisted streak before close = %+v, err = %v", state, err)
		}
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		<-done

		var remainingCalls atomic.Int32
		secondProvider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			n := remainingCalls.Add(1)
			return guardToolReply(fmt.Sprintf("after-reopen-%d", n), "guard", `{"loop":1}`), nil
		})
		second, err := OpenWithOptions(ctx, path, sdk.Config{
			Provider: secondProvider, Model: "test", Tools: []agent.Tool{tool},
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := second.Close(); err != nil {
				t.Error(err)
			}
		}()
		var failure *RunFailure
		if err := second.Resume(ctx); !errors.As(err, &failure) || failure.Code != "doom_loop" {
			t.Fatalf("Resume = %v, want doom_loop", err)
		}
		if got := remainingCalls.Load(); got != 1 {
			t.Fatalf("model calls after reopen = %d, want 1", got)
		}
		if got := tool.Calls(); got != 3 {
			t.Fatalf("tool calls across reopen = %d, want 3", got)
		}
		progress, err := second.Progress(ctx)
		if err != nil || progress.RunFailure == nil || progress.RunFailure.Code != "doom_loop" {
			t.Fatalf("progress = %+v, err = %v", progress, err)
		}
	})
}

func TestCanonicalToolArguments(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"key_order_and_spaces", `{ "b": 2, "a": 1 }`, `{"a":1,"b":2}`},
		{"nested", `{"z":[{"b":2,"a":1}],"a":true}`, `{"a":true,"z":[{"a":1,"b":2}]}`},
		{"empty", "", `{}`},
		{"non_object_scalar", `  12  `, `12`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := canonicalToolArguments(json.RawMessage(tc.raw)); got != tc.want {
				t.Fatalf("canonicalToolArguments(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}
