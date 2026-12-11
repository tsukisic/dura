package durablesession_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
)

type batchTool struct {
	spec    agent.ToolSpec
	replay  durable.ReplayPolicy
	version string
	run     func(context.Context) ([]agent.Block, error)
}

func (tool batchTool) Spec() agent.ToolSpec               { return tool.spec }
func (tool batchTool) ReplayPolicy() durable.ReplayPolicy { return tool.replay }
func (tool batchTool) DurableToolVersion() string         { return tool.version }
func (tool batchTool) Execute(ctx context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return tool.run(ctx)
}

type batchSession interface {
	sdk.Conversation
	Prompt(context.Context, string) error
	SetTools([]agent.Tool) (<-chan struct{}, error)
}

func openBatchSession(t *testing.T, ctx context.Context, _ string, cfg sdk.Config) batchSession {
	t.Helper()
	s, err := durablesession.Open(ctx, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func batchModel(names []string, delivered chan<- []agent.Message) *scriptedProvider {
	return &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		var results []agent.Message
		for _, message := range request.Messages {
			if message.Role == "tool" {
				results = append(results, message)
			}
		}
		if len(results) > 0 {
			delivered <- results
			return textReply("done")
		}
		reply := agent.Reply{StopReason: "tool_use"}
		for _, name := range names {
			reply.Content = append(reply.Content, agent.Block{
				Type: "tool_call", ID: name + "-call", Name: name, Arguments: json.RawMessage(`{}`),
			})
		}
		return reply, nil
	}}
}

func awaitBatch[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("batch did not reach the expected boundary")
		var zero T
		return zero
	}
}

func TestToolBatchScheduling(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, tc := range []struct {
			name         string
			global, tool agent.ToolExecutionMode
			parallel     bool
		}{
			{name: "default", parallel: true},
			{name: "global-sequential", global: agent.ToolExecutionSequential, tool: agent.ToolExecutionParallel},
			{name: "tool-sequential", global: agent.ToolExecutionParallel, tool: agent.ToolExecutionSequential},
		} {
			t.Run(engine+"/"+tc.name, func(t *testing.T) {
				t.Setenv("HOME", t.TempDir())
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				started := make(chan string, 2)
				ended := make(chan agent.Event, 2)
				published := make(chan agent.Event, 2)
				delivered := make(chan []agent.Message, 1)
				gate := make(chan struct{})
				newTool := func(name string, mode agent.ToolExecutionMode) batchTool {
					return batchTool{spec: agent.ToolSpec{Name: name, ExecutionMode: mode}, replay: durable.ReplayUnsafe, run: func(ctx context.Context) ([]agent.Block, error) {
						started <- name
						if name == "first" {
							select {
							case <-gate:
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						}
						return []agent.Block{{Type: "text", Text: name}}, nil
					}}
				}
				s := openBatchSession(t, ctx, engine, sdk.Config{Provider: batchModel([]string{"first", "second"}, delivered), Model: "test",
					Tools: []agent.Tool{newTool("first", ""), newTool("second", tc.tool)}, ToolExecution: tc.global})
				s.Subscribe(func(event agent.Event) {
					switch {
					case event.Type == agent.EventToolExecutionEnd:
						ended <- event
					case event.Type == agent.EventMessageEnd && event.Message.Role == "tool":
						published <- event
					}
				})
				done := make(chan error, 1)
				go func() { done <- s.Prompt(ctx, "run tools") }()
				var firstEnd agent.Event
				first := awaitBatch(t, ctx, started)
				replacement := newTool("second", agent.ToolExecutionSequential)
				replacement.version = "replacement"
				drained, err := s.SetTools([]agent.Tool{newTool("first", ""), replacement})
				if err != nil {
					t.Fatal(err)
				}
				if tc.parallel {
					if second := awaitBatch(t, ctx, started); first == second {
						t.Fatalf("executor start names = %q, %q", first, second)
					}
					firstEnd = awaitBatch(t, ctx, ended)
					if firstEnd.ToolCallID != "second-call" {
						t.Fatalf("live completion while first tool was blocked = %q", firstEnd.ToolCallID)
					}
					select {
					case result := <-published:
						t.Fatalf("early transcript result %v", result)
					default:
					}
				} else {
					if first != "first" {
						t.Fatalf("sequential first executor = %q", first)
					}
					select {
					case second := <-started:
						t.Fatalf("executor %s crossed the sequential barrier", second)
					default:
					}
				}
				select {
				case <-drained:
					t.Fatal("catalog pin drained before the blocked executor")
				default:
				}
				close(gate)
				if err := awaitBatch(t, ctx, done); err != nil {
					t.Fatal(err)
				}
				awaitBatch(t, ctx, drained)
				if !tc.parallel {
					firstEnd = awaitBatch(t, ctx, ended)
					if firstEnd.ToolCallID != "first-call" || awaitBatch(t, ctx, started) != "second" {
						t.Fatal("sequential completion order changed")
					}
				}
				secondEnd := awaitBatch(t, ctx, ended)
				ids := map[string]string{firstEnd.ToolCallID: firstEnd.EntryID, secondEnd.ToolCallID: secondEnd.EntryID}
				results := awaitBatch(t, ctx, delivered)
				for i, name := range []string{"first", "second"} {
					msg := awaitBatch(t, ctx, published)
					call := name + "-call"
					if len(results) != 2 || results[i].ToolCallID != call || results[i].IsError ||
						results[i].Content[0].Text != name || msg.Message.ToolCallID != call ||
						msg.EntryID == "" || msg.EntryID != ids[call] {
						t.Fatalf("result %d = %v; message end = %v; live IDs = %v", i, results, msg, ids)
					}
				}
			})
		}
	}
}

func TestToolBatchAbortBoundaries(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, tc := range []struct {
			name    string
			mode    agent.ToolExecutionMode
			started int
		}{
			{"sequential-running", agent.ToolExecutionSequential, 1},
			{"parallel-before-start", agent.ToolExecutionParallel, 0},
			{"parallel-running", agent.ToolExecutionParallel, 2},
		} {
			t.Run(engine+"/"+tc.name, func(t *testing.T) {
				t.Setenv("HOME", t.TempDir())
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				started := make(chan string, 2)
				var tools []agent.Tool
				names := []string{"first", "second"}
				for _, name := range names {
					tools = append(tools, batchTool{
						spec: agent.ToolSpec{Name: name}, replay: durable.ReplaySafe,
						run: func(ctx context.Context) ([]agent.Block, error) {
							started <- name
							<-ctx.Done()
							return nil, ctx.Err()
						},
					})
				}
				s := openBatchSession(t, ctx, engine, sdk.Config{Provider: batchModel(names, make(chan []agent.Message, 1)), Model: "test", Tools: tools, ToolExecution: tc.mode})
				if tc.started == 0 {
					s.Subscribe(func(event agent.Event) {
						if event.Type == agent.EventMessageEnd && event.Message != nil && event.Message.Role == "assistant" {
							s.Abort()
						}
					})
				}
				done := make(chan error, 1)
				go func() { done <- s.Prompt(ctx, "cancel tools") }()
				executed := make(map[string]bool)
				for range tc.started {
					executed[awaitBatch(t, ctx, started)] = true
				}
				if tc.started > 0 {
					s.Abort()
				}
				if err := awaitBatch(t, ctx, done); !errors.Is(err, context.Canceled) {
					t.Fatalf("aborted prompt = %v", err)
				}
				select {
				case name := <-started:
					t.Fatalf("skipped call %q executed", name)
				default:
				}
				messages := s.Messages()
				results := messages[len(messages)-2:]
				for i, name := range names {
					result := results[i]
					wantSkipped := !executed[name]
					if result.ToolCallID != name+"-call" || !result.IsError ||
						strings.Contains(result.Content[0].Text, "skipped before execution") != wantSkipped {
						t.Fatalf("abort result %d = %v", i, result)
					}
				}
			})
		}
	}
}

func crashBatchTools(dir string, hang bool) []agent.Tool {
	var tools []agent.Tool
	for _, name := range []string{"unsafe", "safe", "settled"} {
		policy := durable.ReplayUnsafe
		if name == "safe" {
			policy = durable.ReplaySafe
		}
		tools = append(tools, batchTool{spec: agent.ToolSpec{Name: name}, replay: policy, version: "v1", run: func(ctx context.Context) ([]agent.Block, error) {
			intent, ok := durable.ToolIntentFromContext(ctx)
			if !ok {
				return nil, errors.New("missing committed intent")
			}
			file, err := os.OpenFile(filepath.Join(dir, name+".attempts"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
			if err != nil {
				return nil, err
			}
			_, writeErr := fmt.Fprintln(file, intent.ID)
			if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
				return nil, err
			}
			if hang && name != "settled" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []agent.Block{{Type: "text", Text: name}}, nil
		}})
	}
	return tools
}

func TestToolBatchCrashProcess(t *testing.T) {
	dir := os.Getenv("DURA_BATCH_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess helper")
	}
	t.Setenv("HOME", t.TempDir())
	names := []string{"unsafe", "safe", "settled"}
	s, err := durablesession.Open(t.Context(), filepath.Join(dir, "session.sqlite"),
		sdk.Config{Model: "test", Provider: batchModel(names, make(chan []agent.Message, 1)), Tools: crashBatchTools(dir, true)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	s.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventToolExecutionEnd && event.ToolCallID == "settled-call" && event.Error == "" {
			fmt.Fprintln(os.Stdout, "settled receipt")
		}
	})
	t.Fatalf("crash child returned: %v", s.Prompt(t.Context(), "exercise independent effects"))
}

func TestToolBatchProcessCrashAndReopen(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "session.sqlite")
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestToolBatchCrashProcess$")
	command.Env = append(os.Environ(), "DURA_BATCH_CRASH_DIR="+dir)
	out, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	attempts := func(name string) []string {
		data, err := os.ReadFile(filepath.Join(dir, name+".attempts"))
		if err != nil {
			return nil
		}
		return strings.Fields(string(data))
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	settled := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(out)
		for scanner.Scan() {
			if strings.TrimSpace(scanner.Text()) == "settled receipt" {
				settled <- true
				return
			}
		}
		settled <- false
	}()
	if !awaitBatch(t, ctx, settled) {
		t.Fatal("crash child exited before committing its completed receipt")
	}
	for len(attempts("unsafe")) == 0 || len(attempts("safe")) == 0 {
		awaitBatch(t, ctx, ticker.C)
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := command.Wait(); !errors.As(err, &exit) || exit.Success() {
		t.Fatalf("crash child exit = %v", err)
	}

	unsafeBefore, safeBefore, settledBefore := attempts("unsafe"), attempts("safe"), attempts("settled")
	if unsafeBefore[0] == safeBefore[0] || safeBefore[0] == settledBefore[0] || unsafeBefore[0] == settledBefore[0] {
		t.Fatalf("expected three independent intent IDs: %v %v %v", unsafeBefore, safeBefore, settledBefore)
	}

	names := []string{"unsafe", "safe", "settled"}
	delivered := make(chan []agent.Message, 1)
	s, err := durablesession.Open(ctx, path, sdk.Config{
		Provider: batchModel(names, delivered), Model: "test", Tools: crashBatchTools(dir, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	if !s.HasPending() || len(s.Messages()) != 2 {
		t.Fatalf("crash should leave the round pending with no projected results: %v", s.Messages())
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	results := awaitBatch(t, ctx, delivered)
	if len(results) != len(names) {
		t.Fatalf("tool results = %v", results)
	}
	for i, name := range names {
		result := results[i]
		if result.ToolCallID != name+"-call" || result.IsError != (name == "unsafe") {
			t.Fatalf("tool result %d = %v", i, result)
		}
		if name == "unsafe" && !strings.Contains(result.Content[0].Text, "external outcome unknown") {
			t.Fatalf("unsafe result = %v", result)
		}
	}
	safeAfter := attempts("safe")
	if !reflect.DeepEqual(attempts("unsafe"), unsafeBefore) || !reflect.DeepEqual(attempts("settled"), settledBefore) {
		t.Fatal("an unsafe intent or completed receipt was executed again")
	}
	if len(safeAfter) != 2 || safeAfter[1] != safeBefore[0] {
		t.Fatalf("safe replay must reuse its own intent: %v -> %v", safeBefore, safeAfter)
	}
}
