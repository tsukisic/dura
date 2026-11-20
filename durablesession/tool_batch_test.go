package durablesession_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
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

func openBatchSession(t *testing.T, ctx context.Context, engine string, cfg session.Config) batchSession {
	t.Helper()
	if engine == "durable" {
		s, err := durablesession.Open(ctx, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s, err := session.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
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
				s := openBatchSession(t, ctx, engine, session.Config{Provider: batchModel([]string{"first", "second"}, delivered), Model: "test",
					Tools: []agent.Tool{newTool("first", ""), newTool("second", tc.tool)}, ToolExecution: tc.global})
				var wire bytes.Buffer
				detach := rpc.WriteEvents(s, &wire, func(err error) { t.Error(err) })
				defer detach()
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
				replacement.run = func(context.Context) ([]agent.Block, error) { return nil, errors.New("wrong generation") }
				drained, err := s.SetTools([]agent.Tool{replacement})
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
				assertBatchRPC(t, &wire, []string{firstEnd.ToolCallID, secondEnd.ToolCallID}, ids)
			})
		}
	}
}

func assertBatchRPC(t *testing.T, wire io.Reader, endOrder []string, entryIDs map[string]string) {
	t.Helper()
	type toolResult struct {
		Role       string
		ToolCallID string `json:"toolCallId"`
		ToolName   string `json:"toolName"`
	}
	var endCalls, messageCalls []string
	decoder := json.NewDecoder(wire)
	for {
		var event struct {
			Type        string
			EntryID     string `json:"entryId"`
			ToolCallID  string `json:"toolCallId"`
			Message     toolResult
			ToolResults []toolResult `json:"toolResults"`
		}
		if err := decoder.Decode(&event); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatal(err)
		}
		switch event.Type {
		case "tool_execution_end":
			endCalls = append(endCalls, event.ToolCallID)
			if event.EntryID != entryIDs[event.ToolCallID] {
				t.Fatalf("RPC completion entry ID = %q for %q", event.EntryID, event.ToolCallID)
			}
		case "message_end":
			if event.Message.Role == "toolResult" {
				messageCalls = append(messageCalls, event.Message.ToolCallID)
				if event.EntryID != entryIDs[event.Message.ToolCallID] || event.Message.ToolName+"-call" != event.Message.ToolCallID {
					t.Fatalf("RPC result metadata = %+v", event)
				}
			}
		case "turn_end":
			if results := event.ToolResults; len(results) > 0 &&
				(len(results) != 2 || results[0].ToolCallID != "first-call" || results[1].ToolCallID != "second-call") {
				t.Fatalf("RPC turn results = %+v", results)
			}
		}
	}
	if !reflect.DeepEqual(endCalls, endOrder) || !reflect.DeepEqual(messageCalls, []string{"first-call", "second-call"}) {
		t.Fatalf("RPC completion order = %v, result order = %v", endCalls, messageCalls)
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
				s := openBatchSession(t, ctx, engine, session.Config{Provider: batchModel(names, make(chan []agent.Message, 1)), Model: "test", Tools: tools, ToolExecution: tc.mode})
				if tc.started == 0 {
					s.Subscribe(func(event agent.Event) {
						if event.Type == agent.EventToolExecutionStart && event.ToolCallID == "second-call" {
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
	dir := os.Getenv("GOPI_BATCH_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess helper")
	}
	var mode agent.ToolExecutionMode
	names := []string{"unsafe", "safe", "settled"}
	if os.Getenv("GOPI_BATCH_CRASH_LEGACY") == "1" {
		mode = agent.ToolExecutionSequential
		names = []string{"settled", "unsafe", "safe"}
	}
	s, err := durablesession.Open(t.Context(), filepath.Join(dir, "session.sqlite"),
		session.Config{Model: "test", Provider: batchModel(names, make(chan []agent.Message, 1)), Tools: crashBatchTools(dir, true), ToolExecution: mode})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventToolExecutionEnd && event.ToolCallID == "settled-call" && event.Error == "" {
			fmt.Fprintln(os.Stdout, "settled receipt")
		}
	})
	t.Fatalf("crash child returned: %v", s.Prompt(t.Context(), "exercise independent effects"))
}

func TestToolBatchProcessCrashAndReopen(t *testing.T) {
	for _, kind := range []string{"parallel", "legacy"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			dir := t.TempDir()
			path := filepath.Join(dir, "session.sqlite")
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestToolBatchCrashProcess$")
			command.Env = append(os.Environ(), "GOPI_BATCH_CRASH_DIR="+dir)
			if kind == "legacy" {
				command.Env = append(command.Env, "GOPI_BATCH_CRASH_LEGACY=1")
			}
			out, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			command.Stderr = os.Stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			settled := make(chan bool, 1)
			go func() {
				scanner := bufio.NewScanner(out)
				for scanner.Scan() {
					if scanner.Text() == "settled receipt" {
						settled <- true
						return
					}
				}
				settled <- false
			}()
			defer func() {
				if command.ProcessState == nil {
					_ = command.Process.Kill()
					_ = command.Wait()
				}
			}()
			attempts := func(name string) []string {
				t.Helper()
				data, err := os.ReadFile(filepath.Join(dir, name+".attempts"))
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
				return strings.Fields(string(data))
			}
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			if !awaitBatch(t, ctx, settled) {
				t.Fatal("crash child exited before committing its completed receipt")
			}
			for len(attempts("unsafe")) == 0 || (kind == "parallel" && len(attempts("safe")) == 0) {
				awaitBatch(t, ctx, ticker.C)
			}
			if err := command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := command.Wait(); !errors.As(err, &exit) || exit.ProcessState.Success() {
				t.Fatalf("crash child exit = %v", err)
			}

			unsafeBefore, safeBefore, settledBefore := attempts("unsafe"), attempts("safe"), attempts("settled")
			db, err := sql.Open("sqlite", "file:"+path+"?mode=rw")
			if err != nil {
				t.Fatal(err)
			}
			var settledID string
			err = db.QueryRowContext(ctx, "SELECT intent_id FROM tools WHERE name = 'settled' AND status = 'completed'").Scan(&settledID)
			if err != nil || len(settledBefore) != 1 || settledID != settledBefore[0] {
				db.Close()
				t.Fatalf("completed receipt intent = %q, err = %v, effects = %v", settledID, err, settledBefore)
			}
			names := []string{"unsafe", "safe", "settled"}
			if kind == "legacy" {
				names = []string{"settled", "unsafe", "safe"}
				// Recreate the earlier on-disk shape: one result is already
				// projected, and only nextTool identifies the next slot.
				result, err := db.ExecContext(ctx, `UPDATE tasks
					SET checkpoint = json_remove(checkpoint, '$.toolMode', '$.request.toolExecution')
					WHERE json_extract(checkpoint, '$.nextTool') = 1`)
				if err != nil {
					db.Close()
					t.Fatal(err)
				}
				if rows, err := result.RowsAffected(); err != nil || rows != 1 {
					t.Fatalf("legacy checkpoint rows = %d, err = %v", rows, err)
				}
			} else if unsafeBefore[0] == safeBefore[0] || safeBefore[0] == settledBefore[0] || unsafeBefore[0] == settledBefore[0] {
				t.Fatalf("expected three independent intent IDs: %v %v %v", unsafeBefore, safeBefore, settledBefore)
			}

			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			delivered := make(chan []agent.Message, 1)
			s, err := durablesession.Open(ctx, path, session.Config{
				Provider: batchModel(names, delivered), Model: "test", Tools: crashBatchTools(dir, false),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if !s.HasPending() || (kind == "parallel" && len(s.Messages()) != 2) {
				t.Fatalf("crash should leave the parallel batch pending with no projected results: %v", s.Messages())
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
			if kind == "legacy" {
				if len(safeBefore) != 0 || len(safeAfter) != 1 {
					t.Fatalf("legacy next slot attempts = %v -> %v", safeBefore, safeAfter)
				}
			} else if len(safeAfter) != 2 || safeAfter[1] != safeBefore[0] {
				t.Fatalf("safe replay must reuse its own intent: %v -> %v", safeBefore, safeAfter)
			}
		})
	}
}
