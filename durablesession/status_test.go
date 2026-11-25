package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

func TestApprovalStatusAndTaskControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "approval.sqlite")
	results := make(chan []agent.Message, 1)
	cfg := parkCrashConfig(dir, true, false, batchModel([]string{"park", "ordinary"}, results))
	woke, settle := make(chan struct{}), make(chan struct{})
	approval := cfg.Tools[0].(durabletool.ToolRegistration)
	run := approval.Run
	approval.Run = func(ctx context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
		if call.Wake != nil {
			close(woke)
			select {
			case <-settle:
			case <-ctx.Done():
				return durabletool.ToolExecution{}, ctx.Err()
			}
		}
		return run(ctx, call)
	}
	cfg.Tools[0] = approval
	open := func() *durablesession.Session {
		t.Helper()
		s, err := durablesession.Open(ctx, path, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open()
	err := s.Prompt(ctx, "request approval")
	if sdk.ErrSessionParked != durabletool.ErrSessionParked ||
		!errors.Is(err, sdk.ErrSessionParked) || !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("parked sentinel: %v", err)
	}
	before, err := s.SessionStatus(ctx)
	if err != nil || !before.HasPending || !before.Parked {
		t.Fatalf("just parked: %+v, %v", before, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	list, err := s.Tasks(ctx)
	if err != nil || list.SelectionID != 1 || len(list.Tasks) != 2 {
		t.Fatalf("reopened tasks: %+v, %v", list, err)
	}
	task := list.Tasks[0]
	if task.Name != "park" || task.CallID != "park-call" || task.Status != "sleeping" || task.HasResult || task.IsError {
		t.Fatalf("approval task: %+v", task)
	}
	reopened, err := s.SessionStatus(ctx)
	if err != nil || reopened.SelectionID != list.SelectionID || reopened.Engine != "durable" ||
		!reopened.HasPending || !reopened.Parked || !reflect.DeepEqual(reopened.Progress, before.Progress) ||
		reopened.Progress == nil || reopened.Progress.Assistant != nil || len(reopened.Progress.Tools) != 2 {
		t.Fatalf("reopened status: %+v, progress=%+v, err=%v", reopened, reopened.Progress, err)
	}
	progress := reopened.Progress.Tools[0]
	if progress.RequestID == "" || progress.TaskID != task.TaskID || progress.CallID != task.CallID ||
		progress.Name != task.Name || progress.Index != 0 || progress.Status != "sleeping" {
		t.Fatalf("parked tool progress: %+v", progress)
	}
	reopened.Progress.Tools[0].Name = "edited by caller"
	for _, want := range []sdk.TaskSignalResult{sdk.TaskSignalDelivered, sdk.TaskSignalDuplicate} {
		got, err := s.SignalTask(ctx, list.SelectionID, task.TaskID, "approval", json.RawMessage("true"))
		if err != nil || got != want {
			t.Fatalf("signal: got %q, %v, want %q", got, err, want)
		}
	}
	ready, err := s.SessionStatus(ctx)
	if err != nil || !ready.HasPending || ready.Parked || ready.Progress == nil || ready.Progress.Tools[0] != progress {
		t.Fatalf("signaled status: %+v, progress=%+v, err=%v", ready, ready.Progress, err)
	}
	if err := s.ResumeSelection(ctx, 2); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("resume with wrong selection: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- s.ResumeSelection(ctx, 1) }()
	awaitBatch(t, ctx, woke)
	running, err := s.SessionStatus(ctx)
	if err != nil || !running.HasPending || running.Parked || running.Progress == nil || running.Progress.Tools[0].Status != "running" {
		t.Fatalf("running status: %+v, progress=%+v, err=%v", running, running.Progress, err)
	}
	close(settle)
	if err := awaitBatch(t, ctx, done); err != nil {
		t.Fatal(err)
	}
	if got := awaitBatch(t, ctx, results); len(got) != 2 || got[0].Content[0].Text != "approved" || got[0].IsError {
		t.Fatalf("model received results: %+v", got)
	}
	if status, err := s.SessionStatus(ctx); err != nil || status.HasPending || status.Parked || status.Progress != nil {
		t.Fatalf("settled status: %+v, %v", status, err)
	}
	if completed, err := s.Tasks(ctx); err != nil || len(completed.Tasks) != 2 ||
		!completed.Tasks[0].HasResult || completed.Tasks[0].IsError || completed.Tasks[0].Status != "completed" {
		t.Fatalf("completed tasks: %+v, %v", completed, err)
	}
}

func TestCancelTaskAndAbortPendingCleanUpApprovalSiblings(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	siblingDir := t.TempDir()
	cfg := parkCrashConfig(dir, true, false, batchModel([]string{"park", "sibling"}, make(chan []agent.Message, 1)))
	sibling := parkCrashConfig(siblingDir, true, false, cfg.Provider).Tools[0].(durabletool.ToolRegistration)
	sibling.Definition.Name = "sibling"
	cfg.Tools[1] = sibling
	cfg.ToolExecution = agent.ToolExecutionParallel
	s, err := durablesession.OpenMemory(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Prompt(ctx, "wait for two approvals"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatalf("prompt: %v", err)
	}
	list, err := s.Tasks(ctx)
	if err != nil || len(list.Tasks) != 2 {
		t.Fatalf("tasks: %+v, %v", list, err)
	}
	first, second := list.Tasks[0], list.Tasks[1]
	if err := s.CancelTask(ctx, list.SelectionID, first.TaskID); err != nil {
		t.Fatal(err)
	}
	if result, err := s.SignalTask(ctx, list.SelectionID, first.TaskID, "approval", json.RawMessage("true")); err != nil || result != sdk.TaskSignalClosed {
		t.Fatalf("canceled task signal: %q, %v", result, err)
	}
	// Resume settles the cancellation while the sibling still awaits approval.
	if err := s.Resume(ctx); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatalf("resume: %v", err)
	}
	updated, err := s.Tasks(ctx)
	if err != nil || len(updated.Tasks) != 2 || updated.Tasks[1] != second ||
		updated.Tasks[0].Status != string(durable.Canceled) || !updated.Tasks[0].HasResult || !updated.Tasks[0].IsError {
		t.Fatalf("tasks after individual cancel: %+v, %v", updated, err)
	}
	if _, err := os.Stat(filepath.Join(siblingDir, "canceled")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("sibling cleaned up early: %v", err)
	}
	if err := s.AbortPending(ctx, list.SelectionID, list.GenerationID); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{dir, siblingDir} {
		log, err := os.ReadFile(filepath.Join(dir, "canceled"))
		if err != nil || string(log) != "{\"ticket\":7}\n" {
			t.Fatalf("cleanup log: %q, %v", log, err)
		}
	}
	status, err := s.SessionStatus(ctx)
	if err != nil || status.HasPending || status.Parked || status.Progress != nil {
		t.Fatalf("aborted status: %+v, %v", status, err)
	}
	messages := s.Messages()
	if len(messages) != 4 || messages[2].ToolCallID != first.CallID || !messages[2].IsError ||
		messages[3].ToolCallID != second.CallID || !messages[3].IsError {
		t.Fatalf("aborted round: %+v", messages)
	}
}

func TestAbortPendingFencesGenerationAndEmitsNoStaleEvents(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	p := compactionStream(func(_ context.Context, req agent.Request) (agent.Reply, error) {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return compactionReply("approved"), nil
		}
		return agent.Reply{StopReason: "tool_use", Content: []agent.Block{
			{Type: "tool_call", ID: "approval", Name: "park", Arguments: json.RawMessage("{}")},
		}}, nil
	})
	s := openCompactionSession(t, filepath.Join(dir, "same.sqlite"), parkCrashConfig(dir, true, false, p))
	park := func(prompt string) sdk.TaskList {
		t.Helper()
		if err := s.Prompt(ctx, prompt); !errors.Is(err, sdk.ErrSessionParked) {
			t.Fatalf("park %s: %v", prompt, err)
		}
		list, err := s.Tasks(ctx)
		if err != nil || list.GenerationID == 0 || len(list.Tasks) != 1 {
			t.Fatalf("tasks for %s: %+v, %v", prompt, list, err)
		}
		return list
	}
	a := park("A")
	if result, err := s.SignalTask(ctx, a.SelectionID, a.Tasks[0].TaskID, "approval", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal A: %s, %v", result, err)
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	b := park("B")
	if b.GenerationID == a.GenerationID || b.SelectionID != a.SelectionID {
		t.Fatalf("A=%+v B=%+v", a, b)
	}
	var events []agent.EventType
	detach := s.Subscribe(func(event agent.Event) { events = append(events, event.Type) })
	if err := s.AbortPending(ctx, a.SelectionID, a.GenerationID); !errors.Is(err, sdk.ErrGenerationChanged) {
		t.Fatalf("stale abort: %v", err)
	}
	detach()
	after, err := s.Tasks(ctx)
	status, statusErr := s.SessionStatus(ctx)
	if err != nil || statusErr != nil || !reflect.DeepEqual(b, after) || status.GenerationID != b.GenerationID || !status.Parked || len(events) != 0 {
		t.Fatalf("B changed: list=%+v status=%+v events=%v errors=%v, %v", after, status, events, err, statusErr)
	}
	cleanup := filepath.Join(dir, "canceled")
	if _, err := os.Stat(cleanup); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected cleanup before aborting B: %v", err)
	}
	if err := s.AbortPending(ctx, b.SelectionID, b.GenerationID); err != nil || s.HasPending() {
		t.Fatalf("abort B: pending=%v err=%v", s.HasPending(), err)
	}
	if log, err := os.ReadFile(cleanup); err != nil || string(log) != "{\"ticket\":7}\n" {
		t.Fatalf("cleanup log: %q, %v", log, err)
	}
}
