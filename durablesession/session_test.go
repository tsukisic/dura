package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
)

const crashExitCode = 88

type scriptedProvider struct {
	mu      sync.Mutex
	handler func(agent.Request) (agent.Reply, []agent.Block)
}

func (p *scriptedProvider) Stream(
	_ context.Context, request agent.Request, emit func(agent.Block) error,
) (agent.Reply, error) {
	p.mu.Lock()
	handler := p.handler
	p.mu.Unlock()
	reply, deltas := handler(request)
	for _, block := range deltas {
		if emit != nil {
			if err := emit(block); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return reply, nil
}

func textReply(text string) (agent.Reply, []agent.Block) {
	block := agent.Block{Type: "text", Text: text}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "stop"}, []agent.Block{block}
}

func toolReply(id, name, arguments string) (agent.Reply, []agent.Block) {
	block := agent.Block{
		Type: "tool_call", ID: id, Name: name, Arguments: json.RawMessage(arguments),
	}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "tool_use"}, nil
}

type testTool struct {
	version string
	policy  durable.ReplayPolicy
	result  string
	gate    <-chan struct{}
	started chan<- struct{}
	retired <-chan struct{}
	effect  string
	crash   bool
	calls   atomic.Int32
}

func (t *testTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name: "external", Description: "test external effect",
		Parameters: json.RawMessage(`{"type":"object"}`),
	}
}

func (t *testTool) ReplayPolicy() durable.ReplayPolicy { return t.policy }

func (t *testTool) DurableToolVersion() string { return t.version }

func (t *testTool) Execute(
	ctx context.Context, _ json.RawMessage, notify func(string),
) ([]agent.Block, error) {
	t.calls.Add(1)
	if t.retired != nil {
		select {
		case <-t.retired:
		default:
			return nil, errors.New("new tool started before the old request drained")
		}
	}
	if t.started != nil {
		select {
		case t.started <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if t.gate != nil {
		select {
		case <-t.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if notify != nil {
		notify("executed " + t.version)
	}
	if t.effect != "" {
		intent, ok := durablesession.ToolIntentFromContext(ctx)
		if !ok {
			return nil, errors.New("tool intent is unavailable")
		}
		file, err := os.OpenFile(t.effect, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		_, writeErr := file.WriteString(intent.ID + "\n")
		syncErr := file.Sync()
		closeErr := file.Close()
		if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
			return nil, err
		}
		if t.crash {
			os.Exit(crashExitCode)
		}
	}
	return []agent.Block{{Type: "text", Text: t.result}}, nil
}

func TestReplaySafeAndUnsafeAcrossProcessCrash(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name          string
		policy        durable.ReplayPolicy
		attempts      int
		recoveryCalls int32
		expected      string
	}{
		{"safe", durable.ReplaySafe, 2, 1, "ok:safe-result"},
		{"unsafe", durable.ReplayUnsafe, 1, 0, "unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			path := filepath.Join(dir, "session.sqlite")
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableSessionCrashProcess$")
			command.Env = append(os.Environ(),
				"DURA_DURABLE_CRASH_DIR="+dir,
				"DURA_DURABLE_CRASH_POLICY="+string(test.policy),
			)
			output, err := command.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExitCode {
				t.Fatalf("crash process = %v\n%s", err, output)
			}

			tool := &testTool{
				version: "v1",
				policy:  test.policy,
				result:  "safe-result",
				effect:  filepath.Join(dir, "effects.log"),
			}
			model := &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
				for i := len(request.Messages) - 1; i >= 0; i-- {
					message := request.Messages[i]
					if message.Role != "tool" || len(message.Content) == 0 {
						continue
					}
					if message.IsError {
						return textReply("unknown")
					}
					return textReply("ok:" + message.Content[0].Text)
				}
				return agent.Reply{}, nil
			}}
			reopened, err := durablesession.Open(ctx, path, sdk.Config{
				Provider: model, Model: "scripted", Tools: []agent.Tool{tool},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if !reopened.HasPending() {
				t.Fatal("reopened session has no pending generation")
			}
			if err := reopened.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			if messages := reopened.Messages(); !messagesContain(messages, test.expected) {
				t.Fatalf("final transcript does not contain %q: %v", test.expected, messages)
			}
			effects, err := os.ReadFile(filepath.Join(dir, "effects.log"))
			if err != nil {
				t.Fatal(err)
			}
			ids := strings.Fields(string(effects))
			if len(ids) != test.attempts {
				t.Fatalf("external attempts = %d, want %d: %v", len(ids), test.attempts, ids)
			}
			if tool.calls.Load() != test.recoveryCalls {
				t.Fatalf("recovery tool calls = %d, want %d", tool.calls.Load(), test.recoveryCalls)
			}
			if len(ids) == 2 && ids[0] != ids[1] {
				t.Fatalf("safe replay changed the durable intent ID: %v", ids)
			}
		})
	}
}

func TestDurableSessionCrashProcess(t *testing.T) {
	t.Parallel()
	dir := os.Getenv("DURA_DURABLE_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess helper")
	}
	policy := durable.ReplayPolicy(os.Getenv("DURA_DURABLE_CRASH_POLICY"))
	tool := &testTool{
		version: "v1",
		policy:  policy,
		result:  "safe-result",
		effect:  filepath.Join(dir, "effects.log"),
		crash:   true,
	}
	model := &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		for _, message := range request.Messages {
			if message.Role == "tool" {
				return textReply("unexpected child continuation")
			}
		}
		return toolReply("call-1", "external", `{}`)
	}}
	conversation, err := durablesession.Open(context.Background(), filepath.Join(dir, "session.sqlite"),
		sdk.Config{Provider: model, Model: "scripted", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	defer conversation.Close()
	_ = conversation.Prompt(context.Background(), "write the external effect")
	t.Fatal("crash process completed without crashing")
}

func TestSetToolsDrainsPinnedRequest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	oldTool := &testTool{
		version: "v1", policy: durable.ReplaySafe, result: "old-result",
		gate: gate, started: started,
	}
	newTool := &testTool{version: "v2", policy: durable.ReplaySafe, result: "new-result"}
	model := &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		switch countToolResults(request.Messages) {
		case 0:
			return toolReply("old-call", "external", `{"generation":1}`)
		case 1:
			return toolReply("new-call", "external", `{"generation":2}`)
		default:
			return textReply("finished")
		}
	}}
	conversation, err := durablesession.Open(ctx, filepath.Join(t.TempDir(), "session.sqlite"),
		sdk.Config{Provider: model, Model: "scripted", Tools: []agent.Tool{oldTool}})
	if err != nil {
		t.Fatal(err)
	}
	defer conversation.Close()

	promptDone := make(chan error, 1)
	go func() { promptDone <- conversation.Prompt(ctx, "run both tool generations") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old tool did not start")
	}
	retired, err := conversation.SetTools([]agent.Tool{newTool})
	if err != nil {
		t.Fatal(err)
	}
	newTool.retired = retired
	select {
	case <-retired:
		t.Fatal("retirement channel closed before the old request finished")
	default:
	}
	close(gate)
	if err := <-promptDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-retired:
	default:
		t.Fatal("retirement channel remained open after the old request finished")
	}
	if oldTool.calls.Load() != 1 || newTool.calls.Load() != 1 {
		t.Fatalf("tool calls old=%d new=%d, want 1 each", oldTool.calls.Load(), newTool.calls.Load())
	}
}

func TestOpenMemoryAllowsEmptyModel(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	if _, err := durablesession.OpenMemory(ctx, sdk.Config{}); err == nil {
		t.Fatal("OpenMemory without provider should fail")
	}
	provider := &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) {
		return textReply("ok")
	}}
	s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: provider})
	if err != nil {
		t.Fatalf("OpenMemory with empty model: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("close session: %v", err)
		}
	}()
	if got := s.Model(); got != "" {
		t.Fatalf("initial Model() = %q, want empty", got)
	}
	if err := s.SetModel("alive/demo"); err != nil {
		t.Fatalf("SetModel: %v", err)
	}
	if got := s.Model(); got != "alive/demo" {
		t.Fatalf("Model() after SetModel = %q, want alive/demo", got)
	}
}

func countToolResults(messages []agent.Message) int {
	count := 0
	for _, message := range messages {
		if message.Role == "tool" {
			count++
		}
	}
	return count
}

func messagesContain(messages []agent.Message, text string) bool {
	for _, message := range messages {
		for _, block := range message.Content {
			if strings.Contains(block.Text, text) {
				return true
			}
		}
	}
	return false
}
