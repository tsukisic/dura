package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type countingSessionFactory struct {
	customToolSessionFactory
	opens atomic.Int32
}

func TestApproveRetryRequiresClosedACPSession(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	root := shortTempDir(t)
	server, attempts := newFakeOpenAIHTTPServer(t, func(attempt int32) (int, string) {
		if attempt == 1 {
			return http.StatusUnauthorized, "unauthorized"
		}
		return http.StatusOK, "approved"
	})
	instance, err := daemon.Start(ctx, daemon.Config{
		DataDir: filepath.Join(root, "data"), MemoryDir: filepath.Join(root, "mem"),
		HomeDir: filepath.Join(root, "home"), DefaultCWD: root, Model: "test-model",
		DefaultSandboxMode: "danger-full-access", API: "openai-completions",
		BaseURL: server.URL + "/v1", APIKey: "test", DisableMemoryLoops: true, TickInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := instance.Close(); err != nil {
			t.Error(err)
		}
	}()
	client := dialACPClient(t, instance.ACPSocketPath())
	defer client.close()
	created := client.call("session/new", map[string]any{"cwd": root})
	if created["error"] != nil {
		t.Fatal(created)
	}
	id := created["result"].(map[string]any)["sessionId"].(string)
	failed := client.call("session/prompt", map[string]any{
		"sessionId": id, "prompt": []map[string]string{{"type": "text", "text": "answer"}},
	})
	if failed["error"] == nil {
		t.Fatalf("expected failed prompt: %v", failed)
	}
	run, ok, err := instance.Store().GetSupervisedRun(ctx, id)
	if err != nil || !ok || run.State != daemon.RunStateNeedsAttention {
		t.Fatalf("run = %+v, %v", run, err)
	}
	approval := daemon.ApproveRequest{SessionDB: run.SessionDB, Action: "retry", ExpectedIncidentSeq: run.IncidentSeq}
	if _, err := instance.Approve(ctx, approval); err == nil || attempts.Load() != 1 {
		t.Fatalf("approve with ACP attached = %v, HTTP calls=%d", err, attempts.Load())
	}
	if result := client.call("session/close", map[string]any{"sessionId": id}); result["error"] != nil {
		t.Fatal(result)
	}
	if _, err := instance.Approve(ctx, approval); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, "approved retry completed", func() bool {
		run, ok, err := instance.Store().GetSupervisedRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return ok && run.State == daemon.RunStateCompleted
	})
	if attempts.Load() != 2 {
		t.Fatalf("HTTP calls = %d", attempts.Load())
	}
}

func (factory *countingSessionFactory) OpenSession(ctx context.Context, params daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	factory.opens.Add(1)
	return factory.customToolSessionFactory.OpenSession(ctx, params)
}

func TestACPParkedTaskResumeAndSupervisorHandoff(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	root := shortTempDir(t)
	var cancels atomic.Int32
	deadline := time.Now().Add(time.Hour)
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "approval"},
		Run: func(_ context.Context, invocation durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if invocation.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Until: deadline, Signals: []string{"approve"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output: []agent.Block{{Type: "text", Text: string(invocation.Wake.Reason)}},
			}}, nil
		},
		Cancel: func(context.Context, durabletool.ToolInvocation) error {
			cancels.Add(1)
			return nil
		},
	}
	factory := &countingSessionFactory{customToolSessionFactory: customToolSessionFactory{
		tools: []agent.Tool{tool},
		prov: &scriptedProvider{handler: func(_ int, request agent.Request) (agent.Reply, error) {
			if request.Messages[len(request.Messages)-1].Role == "tool" {
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "settled"}}}, nil
			}
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "approval-call", Name: "approval", Arguments: json.RawMessage("{}"),
			}}}, nil
		}},
	}}
	instance, err := daemon.Start(ctx, daemon.Config{
		DataDir: filepath.Join(root, "data"), MemoryDir: filepath.Join(root, "mem"),
		HomeDir: filepath.Join(root, "home"), DefaultCWD: root, Model: "test-model",
		SessionFactory: factory, DisableMemoryLoops: true, TickInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := instance.Close(); err != nil {
			t.Error(err)
		}
	}()
	client := dialACPClient(t, instance.ACPSocketPath())
	t.Cleanup(client.close)
	call := func(method string, params any) map[string]any {
		t.Helper()
		response := client.call(method, params)
		if response["error"] != nil {
			t.Fatalf("%s: %v", method, response["error"])
		}
		return response["result"].(map[string]any)
	}
	id := call("session/new", map[string]any{"cwd": root})["sessionId"].(string)
	params := map[string]any{"sessionId": id}
	prompt := func(text string) {
		t.Helper()
		result := call("session/prompt", map[string]any{
			"sessionId": id, "prompt": []map[string]string{{"type": "text", "text": text}},
		})
		if result["stopReason"] != "parked" {
			t.Fatalf("prompt = %v", result)
		}
	}
	prompt("approve with RPC")
	tasks := call("session/tasks", params)["tasks"].([]any)
	taskID := tasks[0].(map[string]any)["taskId"]
	if result := call("session/signal_task", map[string]any{"sessionId": id, "taskId": taskID, "key": "approve", "value": true}); result["result"] != "delivered" {
		t.Fatalf("signal = %v", result)
	}
	if result := call("session/resume_turn", params); result["stopReason"] != "end_turn" {
		t.Fatalf("resume = %v", result)
	}
	prompt("hand over on disconnect")
	run, ok, err := instance.Store().GetSupervisedRun(ctx, id)
	if err != nil || !ok || run.State != daemon.RunStateParked {
		t.Fatalf("parked run = %+v, %v", run, err)
	}
	busy := client.call("session/prompt", map[string]any{
		"sessionId": id, "prompt": []map[string]string{{"type": "text", "text": "while parked"}},
	})
	if busy["error"] == nil {
		t.Fatalf("prompt while parked = %v, want busy error", busy)
	}
	if run, ok, err = instance.Store().GetSupervisedRun(ctx, id); err != nil || !ok || run.State != daemon.RunStateParked {
		t.Fatalf("run after refused prompt = %+v, %v", run, err)
	}
	client.close()
	var parked durable.RawInspection
	waitForCondition(t, 3*time.Second, "parked session owner released", func() bool {
		owner, err := durable.AcquireOwnership(run.SessionDB)
		if errors.Is(err, durable.ErrOwnerLocked) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		parked, err = owner.InspectRaw(ctx)
		if err := errors.Join(err, owner.Close()); err != nil {
			t.Fatal(err)
		}
		return true
	})
	instance.ReconcileSupervisedRuns(ctx)
	if !parked.Parked || parked.CancelRequested || len(parked.InFlightTools()) != 0 || cancels.Load() != 0 || factory.opens.Load() != 1 {
		t.Fatalf("disconnected run: parked=%v canceled=%v intents=%d aborts=%d opens=%d", parked.Parked,
			parked.CancelRequested, len(parked.InFlightTools()), cancels.Load(), factory.opens.Load())
	}
	var runtime *durable.Runtime
	waitForCondition(t, 3*time.Second, "acquire parked session for signal", func() bool {
		var err error
		runtime, err = durable.Open(run.SessionDB)
		if errors.Is(err, durable.ErrOwnerLocked) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return true
	})
	for _, task := range parked.LiveTasks {
		if task.Kind == "dura.conversation.tool" {
			if _, err := runtime.Signal(ctx, task.ID, "approve", true); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, "supervisor completed the parked run", func() bool {
		run, ok, err := instance.Store().GetSupervisedRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return ok && run.State == daemon.RunStateCompleted
	})
}
