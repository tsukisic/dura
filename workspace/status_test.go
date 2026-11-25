package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

func approvalWorkspaceConfig() sdk.Config {
	return sdk.Config{
		Model: "test",
		Provider: providerFunc(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
			if req.Messages[len(req.Messages)-1].Role == "tool" {
				return reply(ctx, req, emit)
			}
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{
				{Type: "tool_call", ID: "approval-call", Name: "approve", Arguments: json.RawMessage("{}")},
			}}, nil
		}),
		Tools: []agent.Tool{durabletool.ToolRegistration{
			Definition: agent.ToolSpec{Name: "approve"},
			Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
				if call.Wake == nil {
					return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"approval"}}}, nil
				}
				return durabletool.ToolExecution{Result: &durabletool.ToolResult{
					Output: []agent.Block{{Type: "text", Text: string(call.Wake.Value)}},
				}}, nil
			},
		}},
	}
}

func parkedWorkspace(t *testing.T, path string) *workspace.Workspace {
	t.Helper()
	w, err := workspace.Open(t.Context(), path, "durable", approvalWorkspaceConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.Prompt(t.Context(), "request approval"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatalf("prompt: %v", err)
	}
	return w
}

func approvalTasks(t *testing.T, w *workspace.Workspace, selectionID uint64) sdk.TaskList {
	t.Helper()
	list, err := w.Tasks(t.Context())
	if err != nil || list.SelectionID != selectionID || len(list.Tasks) != 1 || list.Tasks[0].Status != "sleeping" {
		t.Fatalf("task list: %+v, %v", list, err)
	}
	return list
}

func rejectStaleControls(t *testing.T, w *workspace.Workspace, list sdk.TaskList) {
	t.Helper()
	ctx := t.Context()
	id := list.Tasks[0].TaskID
	if result, err := w.SignalTask(ctx, list.SelectionID, id, "approval", json.RawMessage("false")); !errors.Is(err, sdk.ErrSelectionChanged) || result != "" {
		t.Fatalf("stale signal: %q, %v", result, err)
	}
	if err := w.CancelTask(ctx, list.SelectionID, id); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("stale cancel: %v", err)
	}
	if err := w.AbortPending(ctx, list.SelectionID, list.GenerationID); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("stale abort: %v", err)
	}
	if err := w.ResumeSelection(ctx, list.SelectionID); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("stale resume: %v", err)
	}
}

func TestWorkspaceRejectsStaleControlsForIdenticalSQLiteTaskIDs(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	pathA := filepath.Join(dir, "a.sqlite")
	pathB := filepath.Join(dir, "b.sqlite")
	seed := parkedWorkspace(t, pathB)
	before := approvalTasks(t, seed, 1)
	receipts, err := seed.DurableTools().ToolTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	w := parkedWorkspace(t, pathA)
	stale := approvalTasks(t, w, 1)
	if stale.Tasks[0].TaskID != before.Tasks[0].TaskID {
		t.Fatalf("fixture task ID mismatch: A=%+v B=%+v", stale, before)
	}
	if err := w.Switch(ctx, pathB); err != nil {
		t.Fatal(err)
	}
	rejectStaleControls(t, w, stale)
	after := approvalTasks(t, w, 2)
	gotReceipts, err := w.DurableTools().ToolTasks(ctx)
	if err != nil || !reflect.DeepEqual(gotReceipts, receipts) || !reflect.DeepEqual(after.Tasks, before.Tasks) {
		t.Fatalf("B receipts changed: %+v, %v", gotReceipts, err)
	}
	status, err := w.SessionStatus(ctx)
	if err != nil || status.SelectionID != 2 || !status.Parked || !status.HasPending {
		t.Fatalf("B status: %+v, %v", status, err)
	}
	// A fresh delivery proves the stale signal left B's signal slot empty.
	result, err := w.SignalTask(ctx, after.SelectionID, after.Tasks[0].TaskID, "approval", json.RawMessage("true"))
	if err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("B signal: %q, %v", result, err)
	}
	if err := w.ResumeSelection(ctx, after.SelectionID); err != nil {
		t.Fatal(err)
	}
	messages := w.Messages()
	if len(messages) != 4 || messages[2].Role != "tool" || messages[2].IsError || messages[2].Content[0].Text != "true" {
		t.Fatalf("B settled messages: %+v", messages)
	}
}

func TestWorkspaceSamePathReopenInvalidatesTaskSelection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "same.sqlite")
	w := parkedWorkspace(t, path)
	before := approvalTasks(t, w, 1)
	reserved, reopen := make(chan struct{}), make(chan struct{})
	switched := make(chan error, 1)
	go func() {
		switched <- w.SwitchConfigured(ctx, path, "", func(ctx context.Context, apply workspace.SwitchExecution) error {
			close(reserved)
			select {
			case <-reopen:
				_, err := apply("", nil, "", nil)
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-reserved:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := w.ResumeSelection(ctx, before.SelectionID); !errors.Is(err, sdk.ErrBusy) {
		t.Fatalf("resume during reserved reopen: %v", err)
	}
	close(reopen)
	if err := <-switched; err != nil {
		t.Fatal(err)
	}
	rejectStaleControls(t, w, before)
	after := approvalTasks(t, w, 2)
	if !reflect.DeepEqual(before.Tasks, after.Tasks) {
		t.Fatalf("reopened task list: %+v, want %+v", after.Tasks, before.Tasks)
	}
	status, err := w.SessionStatus(ctx)
	if err != nil || status.SelectionID != 2 || !status.HasPending || !status.Parked {
		t.Fatalf("reopened parked status: %+v, %v", status, err)
	}
	if err := w.AbortPending(ctx, after.SelectionID, after.GenerationID); err != nil {
		t.Fatal(err)
	}
	status, err = w.SessionStatus(ctx)
	if err != nil || status.SelectionID != 2 || status.HasPending || status.Parked || status.Progress != nil {
		t.Fatalf("reopened and settled status: %+v, %v", status, err)
	}
}

func TestWorkspaceResumeSelectionOnSessionEngine(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pending.jsonl")
	stamp := time.Now()
	writeNativeJournal(t, path, transcript.TranscriptMetadata{ID: "pending", Timestamp: stamp}, []transcript.Entry{{
		ID: "prompt", Time: stamp, Type: transcript.EntryMessage,
		Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "Resume me"}}},
	}})
	w, err := workspace.Open(ctx, path, "session", sdk.Config{Provider: providerFunc(reply), Model: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	status, err := w.SessionStatus(ctx)
	if err != nil || !status.HasPending {
		t.Fatalf("pending status: %+v, %v", status, err)
	}
	if err := w.ResumeSelection(ctx, status.SelectionID); err != nil {
		t.Fatal(err)
	}
	if messages := w.Messages(); len(messages) != 2 || messages[1].Role != "assistant" || w.HasPending() {
		t.Fatalf("resumed history: %+v", messages)
	}
}

func TestWorkspaceStatusOnSessionEngine(t *testing.T) {
	ctx := t.Context()
	w, err := workspace.Open(ctx, "", "session", sdk.Config{Provider: providerFunc(reply), Model: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, id := range []uint64{1, 2} {
		status, err := w.SessionStatus(ctx)
		if err != nil || status != (sdk.SessionStatus{SelectionID: id, Engine: "session"}) {
			t.Fatalf("session status: %+v, %v", status, err)
		}
		list, err := w.Tasks(ctx)
		if !errors.Is(err, sdk.ErrTasksUnsupported) || list.SelectionID != id || len(list.Tasks) != 0 {
			t.Fatalf("unsupported tasks: %+v, %v", list, err)
		}
		if id == 1 {
			if err := w.NewSession(ctx, "", ""); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestWorkspaceAbortPendingFencesGenerationInSameSelection(t *testing.T) {
	ctx := t.Context()
	cfg := approvalWorkspaceConfig()
	var cleanups int
	tool := cfg.Tools[0].(durabletool.ToolRegistration)
	tool.Cancel = func(context.Context, durabletool.ToolInvocation) error {
		cleanups++
		return nil
	}
	cfg.Tools[0] = tool
	w, err := workspace.Open(ctx, filepath.Join(t.TempDir(), "rounds.sqlite"), "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	park := func(prompt string) sdk.TaskList {
		t.Helper()
		if err := w.Prompt(ctx, prompt); !errors.Is(err, sdk.ErrSessionParked) {
			t.Fatalf("park %s: %v", prompt, err)
		}
		return approvalTasks(t, w, 1)
	}
	a := park("A")
	if result, err := w.SignalTask(ctx, a.SelectionID, a.Tasks[0].TaskID, "approval", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal A: %s, %v", result, err)
	}
	if err := w.ResumeSelection(ctx, a.SelectionID); err != nil {
		t.Fatal(err)
	}
	b := park("B")
	if a.GenerationID == 0 || b.GenerationID == 0 || a.GenerationID == b.GenerationID {
		t.Fatalf("generations A=%d, B=%d", a.GenerationID, b.GenerationID)
	}
	if err := w.AbortPending(ctx, a.SelectionID, a.GenerationID); !errors.Is(err, sdk.ErrGenerationChanged) {
		t.Fatalf("stale abort: %v", err)
	}
	status, err := w.SessionStatus(ctx)
	if err != nil || status.GenerationID != b.GenerationID || !status.Parked || cleanups != 0 ||
		!reflect.DeepEqual(approvalTasks(t, w, 1), b) {
		t.Fatalf("B changed: status=%+v cleanups=%d err=%v", status, cleanups, err)
	}
	if err := w.AbortPending(ctx, b.SelectionID, b.GenerationID); err != nil || w.HasPending() || cleanups != 1 {
		t.Fatalf("abort B: pending=%v cleanups=%d err=%v", w.HasPending(), cleanups, err)
	}
}
