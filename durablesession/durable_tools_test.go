package durablesession_test

import (
	"bytes"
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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func durableReply(names ...string) agent.Reply {
	reply := agent.Reply{StopReason: "tool_use"}
	for _, name := range names {
		reply.Content = append(reply.Content, agent.Block{Type: "tool_call", ID: name + "-call", Name: name, Arguments: json.RawMessage("{}")})
	}
	return reply
}

func appendAttempt(path, value string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprintln(file, value)
	return errors.Join(writeErr, file.Close())
}

func parkCrashConfig(dir string, safe, crash bool, model agent.Provider) session.Config {
	policy := durable.ReplayUnsafe
	if safe {
		policy = durable.ReplaySafe
	}
	park := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Replay:     policy, Version: "process-fixture",
		OutputSchema: json.RawMessage(`{"type":"object","required":["approved"],"properties":{"approved":{"type":"boolean"}}}`),
		Run: func(ctx context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				err := appendAttempt(filepath.Join(dir, "park-attempts"), call.IntentID)
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`{"ticket":7}`), Signals: []string{"approval"},
				}}, err
			}
			if string(call.Checkpoint) != `{"ticket":7}` || call.Wake.Reason != durable.WakeSignal || string(call.Wake.Value) != "true" {
				return durabletool.ToolExecution{}, fmt.Errorf("unexpected wake %+v and checkpoint %s", call.Wake, call.Checkpoint)
			}
			if err := appendAttempt(filepath.Join(dir, "wake-attempts"), call.IntentID); err != nil {
				return durabletool.ToolExecution{}, err
			}
			if crash {
				fmt.Println("woken")
				<-ctx.Done()
				return durabletool.ToolExecution{}, ctx.Err()
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output:           []agent.Block{{Type: "text", Text: "approved"}},
				StructuredOutput: json.RawMessage(`{"approved":true}`),
			}}, nil
		},
		Cancel: func(_ context.Context, call durabletool.ToolInvocation) error {
			if call.Wake != nil || string(call.Checkpoint) != `{"ticket":7}` {
				return errors.New("unexpected cancel invocation")
			}
			return appendAttempt(filepath.Join(dir, "canceled"), string(call.Checkpoint))
		},
	}
	sibling := batchTool{spec: agent.ToolSpec{Name: "ordinary"}, replay: durable.ReplayUnsafe, run: func(ctx context.Context) ([]agent.Block, error) {
		intent, ok := durable.ToolIntentFromContext(ctx)
		if !ok {
			return nil, errors.New("ordinary intent is missing")
		}
		err := appendAttempt(filepath.Join(dir, "ordinary-attempts"), intent.ID)
		return []agent.Block{{Type: "text", Text: "ordinary receipt"}}, err
	}}
	return session.Config{Model: "fixture", Provider: model, Tools: []agent.Tool{park, sibling}}
}

func TestDurableToolParkProcess(t *testing.T) {
	if mode := os.Getenv("GOPI_DURABLE_TOOL_CHILD"); mode != "" {
		dir := os.Getenv("GOPI_DURABLE_TOOL_DIR")
		model := &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) {
			return durableReply("park", "ordinary"), nil
		}}
		cfg := parkCrashConfig(dir, os.Getenv("GOPI_DURABLE_TOOL_SAFE") == "true", mode == "wake", model)
		s, err := durablesession.Open(t.Context(), filepath.Join(dir, "session.sqlite"), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if mode == "park" {
			if err := s.Prompt(t.Context(), "start"); !errors.Is(err, durabletool.ErrSessionParked) {
				t.Fatalf("prompt = %v", err)
			}
			fmt.Println("parked")
			<-time.After(30 * time.Second)
		} else if err := s.Resume(t.Context()); err != nil {
			t.Fatal(err)
		}
		return
	}

	for _, kind := range []string{"safe", "unsafe", "cancel"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			path := filepath.Join(dir, "session.sqlite")
			safe := kind == "safe"
			runAndKillToolChild(t, ctx, dir, safe, "park", "parked")
			results := make(chan []agent.Message, 1)
			cfg := parkCrashConfig(dir, safe, false, batchModel([]string{"park", "ordinary"}, results))
			s, err := durablesession.Open(ctx, path, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			tasks, err := s.ToolTasks(ctx)
			if err != nil || len(tasks) != 2 || tasks[0].Status != durable.Sleeping || tasks[1].Status != durable.Completed {
				t.Fatalf("recovered tool tasks = %+v, %v", tasks, err)
			}
			if len(s.Messages()) != 2 {
				t.Fatalf("parked round projected results early: %+v", s.Messages())
			}
			if kind == "cancel" {
				if err := s.CancelTool(ctx, tasks[0].TaskID); err != nil {
					t.Fatal(err)
				}
			} else {
				status, err := s.SignalTool(ctx, tasks[0].TaskID, "approval", json.RawMessage("true"))
				if err != nil || status != durable.SignalDelivered {
					t.Fatalf("signal = %q, %v", status, err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				runAndKillToolChild(t, ctx, dir, safe, "wake", "woken")
				s, err = durablesession.Open(ctx, path, cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			got := awaitBatch(t, ctx, results)
			if len(got) != 2 || got[0].ToolCallID != "park-call" || got[0].IsError == safe ||
				got[1].ToolCallID != "ordinary-call" || got[1].IsError || got[1].Content[0].Text != "ordinary receipt" {
				t.Fatalf("model result order or content = %+v", got)
			}
			receipt, err := s.ToolReceipt(ctx, tasks[0].TaskID)
			if err != nil || receipt.Result == nil {
				t.Fatalf("tool receipt = %+v, %v", receipt, err)
			}
			checkAttempts(t, dir, "park-attempts", 1)
			checkAttempts(t, dir, "ordinary-attempts", 1)
			switch kind {
			case "safe":
				wakes := checkAttempts(t, dir, "wake-attempts", 2)
				if wakes[0] != wakes[1] || wakes[0] == checkAttempts(t, dir, "park-attempts", 1)[0] {
					t.Fatalf("wake replay intent = %v", wakes)
				}
				if string(receipt.Result.StructuredOutput) != `{"approved":true}` {
					t.Fatalf("structured output = %s", receipt.Result.StructuredOutput)
				}
			case "unsafe":
				checkAttempts(t, dir, "wake-attempts", 1)
				checkAttempts(t, dir, "canceled", 1)
				if !strings.Contains(receipt.Result.Output[0].Text, "external outcome unknown") {
					t.Fatalf("unsafe result = %+v", receipt.Result)
				}
			case "cancel":
				checkAttempts(t, dir, "canceled", 1)
				if receipt.Status != durable.Canceled {
					t.Fatalf("canceled status = %q", receipt.Status)
				}
			}
		})
	}
}

func runAndKillToolChild(t *testing.T, ctx context.Context, dir string, safe bool, mode, marker string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableToolParkProcess$")
	cmd.Env = append(os.Environ(), "GOPI_DURABLE_TOOL_CHILD="+mode, "GOPI_DURABLE_TOOL_DIR="+dir, fmt.Sprintf("GOPI_DURABLE_TOOL_SAFE=%t", safe))
	reader, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var found string
	_, scanErr := fmt.Fscanln(reader, &found)
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	if scanErr != nil || found != marker || killErr != nil || waitErr == nil {
		t.Fatalf("child %s marker = %q, scan = %v, kill = %v, wait = %v", mode, found, scanErr, killErr, waitErr)
	}
}

func checkAttempts(t *testing.T, dir, name string, count int) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	lines := strings.Fields(string(data))
	if err != nil || len(lines) != count {
		t.Fatalf("attempts for %s = %v, %v", name, lines, err)
	}
	return lines
}

func TestDurableToolRoundControls(t *testing.T) {
	for _, end := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminate=%t", end), func(t *testing.T) {
			ctx := t.Context()
			requests := make(chan agent.Request, 3)
			model := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
				requests <- req
				if req.Messages[0].Content[0].Text == "original" {
					return durableReply("first", "last"), nil
				}
				return textReply("new context")
			}}
			makeTool := func(name, summary string, terminate bool) durabletool.ToolRegistration {
				return durabletool.ToolRegistration{
					Definition:   agent.ToolSpec{Name: name},
					OutputSchema: json.RawMessage(`{"type":"number"}`),
					Run: func(_ context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
						return durabletool.ToolExecution{Result: &durabletool.ToolResult{
							Output:           []agent.Block{{Type: "text", Text: "tool output"}},
							StructuredOutput: json.RawMessage(`"wrong type"`),
							Control:          durabletool.ToolControl{Terminate: terminate, Handoff: &summary},
						}}, nil
					},
				}
			}
			path := filepath.Join(t.TempDir(), "context.sqlite")
			config := session.Config{Provider: model, Model: "fixture", Tools: []agent.Tool{
				makeTool("first", "first handoff", end), makeTool("last", "last handoff", true),
			}}
			s, err := durablesession.Open(ctx, path, config)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if err := s.Prompt(ctx, "original"); err != nil {
				t.Fatal(err)
			}
			tasks, err := s.ToolTasks(ctx)
			if err != nil || len(tasks) != 2 {
				t.Fatalf("tool discovery = %+v, %v", tasks, err)
			}
			want := []agent.Message{{Role: "user", Content: []agent.Block{{Type: "text", Text: "last handoff"}}}}
			<-requests
			if end {
				if len(requests) != 0 || !reflect.DeepEqual(s.Messages(), want) {
					t.Fatalf("terminate emitted another model request or projected wrong context: %+v", s.Messages())
				}
			} else if req := <-requests; !reflect.DeepEqual(req.Messages, want) {
				t.Fatalf("continued model context = %+v", req.Messages)
			}
			for _, task := range tasks {
				receipt, err := s.ToolReceipt(ctx, task.TaskID)
				if err != nil || receipt.Result == nil || receipt.Result.IsError || receipt.Result.StructuredOutput != nil ||
					!strings.Contains(receipt.Diagnostic, "invalid_structured_output") {
					t.Fatalf("invalid output receipt = %+v, %v", receipt, err)
				}
			}
			entries := s.Entries()
			if entries[2].Message.ToolCallID != "first-call" || entries[3].Message.ToolCallID != "last-call" || entries[4].Type != session.EntryBranch {
				t.Fatalf("transcript order = %+v", entries)
			}
			projection := s.Messages()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = durablesession.Open(ctx, path, config)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(s.Messages(), projection) {
				t.Fatalf("reopened context differs: %+v", s.Messages())
			}
		})
	}
}

func TestDurableToolWaitsOnOwnedTask(t *testing.T) {
	ctx := t.Context()
	var attempts int
	work := durable.TaskDefinition{
		Kind: "fixture.work", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete("work done") })
		}},
	}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "work"},
		Run: func(ctx context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			attempts++
			if call.Wake == nil {
				child, err := call.SubmitChild(ctx, durable.Submission{Kind: work.Kind, Version: work.Version, Key: "job"})
				if err != nil {
					return durabletool.ToolExecution{}, err
				}
				checkpoint, err := json.Marshal(child)
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Checkpoint: checkpoint, On: []durable.TaskID{child}}}, err
			}
			var child durable.TaskID
			err := json.Unmarshal(call.Checkpoint, &child)
			if err != nil || call.Wake.Reason != durable.WakeTasks || !reflect.DeepEqual(call.Wake.Tasks, []durable.TaskID{child}) {
				return durabletool.ToolExecution{}, fmt.Errorf("wrong wake: %+v, %s, %v", call.Wake, call.Checkpoint, err)
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "work finished"}}}}, nil
		},
	}
	results := make(chan []agent.Message, 1)
	s, err := durablesession.OpenMemoryWithOptions(ctx, session.Config{
		Provider: batchModel([]string{"work"}, results), Model: "fixture", Tools: []agent.Tool{tool},
	}, durablesession.Options{Tasks: []durable.TaskDefinition{work}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Prompt(ctx, "run owned task"); err != nil {
		t.Fatal(err)
	}
	got := awaitBatch(t, ctx, results)
	if attempts != 2 || len(got) != 1 || got[0].IsError || got[0].Content[0].Text != "work finished" {
		t.Fatalf("attempts = %d, results = %+v", attempts, got)
	}
}

func TestDurableToolCancelRacingPark(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	started := make(chan durable.TaskID, 1)
	cleanup := make(chan string, 2)
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(ctx context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			started <- call.TaskID
			<-ctx.Done()
			return durabletool.ToolExecution{Park: &durabletool.ToolPark{Checkpoint: json.RawMessage("42"), Signals: []string{"done"}}}, nil
		},
		Cancel: func(ctx context.Context, call durabletool.ToolInvocation) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			cleanup <- string(call.Checkpoint)
			return nil
		},
	}
	results := make(chan []agent.Message, 1)
	wrapped, err := (extensions.Hooks{
		Version: "cancel-fixture",
		ToolCall: func(_ context.Context, call extensions.ToolCall) error {
			if call.ID != "park-call" {
				return fmt.Errorf("unexpected gate call: %+v", call)
			}
			return nil
		},
	}).WrapTools([]agent.Tool{tool})
	if err != nil {
		t.Fatal(err)
	}
	s, err := durablesession.OpenMemory(ctx, session.Config{
		Provider: batchModel([]string{"park"}, results), Model: "fixture", Tools: wrapped,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "run") }()
	id := awaitBatch(t, ctx, started)
	s.Abort()
	if err := awaitBatch(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("abort settlement = %v", err)
	}
	if got := awaitBatch(t, ctx, cleanup); got != "42" || len(cleanup) != 0 {
		t.Fatalf("cleanup checkpoint = %s, further invocations = %d", got, len(cleanup))
	}
	receipt, err := s.ToolReceipt(ctx, id)
	if err != nil || receipt.Status != durable.Canceled || receipt.Result == nil || !receipt.Result.IsError || len(results) != 0 {
		t.Fatalf("abort receipt = %+v, %v, model continuations = %d", receipt, err, len(results))
	}
}

func TestDurableToolWorkspaceRPC(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "session.sqlite")
	results := make(chan []agent.Message, 1)
	cfg := parkCrashConfig(dir, false, false, batchModel([]string{"park", "ordinary"}, results))
	var err error
	cfg.Tools, err = (extensions.Hooks{
		Version: "rpc-fixture",
		ToolResult: func(_ context.Context, result extensions.ToolResult) (extensions.ToolResult, error) {
			if result.Name == "park" {
				if result.ID != "park-call" || string(result.StructuredOutput) != `{"approved":true}` {
					return result, fmt.Errorf("unexpected durable hook result: %+v", result)
				}
				result.Content[0].Text = "edited by hook"
				result.StructuredOutput = json.RawMessage(`{"approved":false}`)
			}
			return result, nil
		},
	}).WrapTools(cfg.Tools)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cfg.Tools[1].(durabletool.DurableTool); ok {
		t.Fatal("wrapper advertised resumable execution for an ordinary tool")
	}
	if _, ok := cfg.Tools[1].(durabletool.ToolCanceler); ok {
		t.Fatal("wrapper advertised cancellation for an ordinary tool")
	}
	open := func() *workspace.Workspace {
		w, err := workspace.Open(ctx, path, "durable", cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	exchange := func(w *workspace.Workspace, commands string) string {
		t.Helper()
		var output bytes.Buffer
		if err := rpc.Run(ctx, w, strings.NewReader(commands), &output); err != nil {
			t.Fatal(err)
		}
		return output.String()
	}

	w := open()
	wire := exchange(w, `{"type":"prompt","message":"run"}`+"\n")
	if !strings.Contains(wire, durabletool.ErrSessionParked.Error()) {
		t.Fatalf("RPC prompt did not park: %s", wire)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	wire = exchange(w, `{"type":"get_tool_tasks"}`+"\n")
	var listed struct {
		Success bool
		Data    struct{ Tasks []durabletool.ToolReceipt }
	}
	if err := json.Unmarshal([]byte(wire), &listed); err != nil || !listed.Success || len(listed.Data.Tasks) != 2 {
		t.Fatalf("RPC tasks = %s, %v", wire, err)
	}
	id := listed.Data.Tasks[0].TaskID
	wire = exchange(w, fmt.Sprintf("{\"type\":\"signal_tool\",\"taskId\":%d,\"key\":\"approval\",\"value\":true}\n{\"type\":\"resume\"}\n", id))
	if !strings.Contains(wire, `"status":"delivered"`) {
		t.Fatalf("RPC signal = %s", wire)
	}
	var resultNames []string
	decoder := json.NewDecoder(strings.NewReader(wire))
	for decoder.More() {
		var event struct {
			Type    string
			Message struct{ Role, ToolName string }
		}
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event.Type == "message_end" && event.Message.Role == "toolResult" {
			resultNames = append(resultNames, event.Message.ToolName)
		}
	}
	if !reflect.DeepEqual(resultNames, []string{"park", "ordinary"}) {
		t.Fatalf("reopened RPC result names = %v", resultNames)
	}
	wire = exchange(w, fmt.Sprintf("{\"type\":\"get_tool_receipt\",\"taskId\":%d}\n", id))
	if !strings.Contains(wire, `"structuredOutput":{"approved":false}`) || !strings.Contains(wire, "edited by hook") {
		t.Fatalf("RPC tool receipt = %s", wire)
	}
}

func TestDurableToolHandoffWithParkedSteering(t *testing.T) {
	ctx := t.Context()
	requests := make(chan agent.Request, 2)
	provider := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		requests <- req
		if req.Messages[0].Content[0].Text == "original" {
			return durableReply("handoff"), nil
		}
		return textReply("finished")
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "handoff"},
		Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"ready"}}}, nil
			}
			summary := "handoff summary"
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Control: durabletool.ToolControl{Handoff: &summary}}}, nil
		},
	}
	s, err := durablesession.OpenMemory(ctx, session.Config{Provider: provider, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Prompt(ctx, "original"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("prompt = %v", err)
	}
	tasks, err := s.ToolTasks(ctx)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tool tasks = %+v, %v", tasks, err)
	}
	if err := s.Steer("queued steering"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SignalTool(ctx, tasks[0].TaskID, "ready", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	<-requests
	got := (<-requests).Messages
	if len(got) != 2 || got[0].Content[0].Text != "handoff summary" || got[1].Content[0].Text != "queued steering" {
		t.Fatalf("model context after handoff = %+v", got)
	}
}
