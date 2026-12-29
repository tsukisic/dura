package tui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/workspace"
)

type approvalProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f approvalProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

// Use a durable checkpoint, signal, and structured receipt tool fixture.
// Gates let the test retry a signal while the resumed tool owns admission.
func approvalConfig(calls int, gate <-chan struct{}, cleanups chan<- string) sdk.Config {
	config := sdk.Config{Model: "fixture", ToolExecution: agent.ToolExecutionParallel}
	config.Provider = approvalProvider(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "Approval checked."}}}, nil
		}
		reply := agent.Reply{StopReason: "tool_use"}
		for i := range calls {
			reply.Content = append(reply.Content, agent.Block{
				Type: "tool_call", ID: fmt.Sprintf("approval-%d", i+1), Name: "approval", Arguments: json.RawMessage("{}"),
			})
		}
		return reply, nil
	})
	config.Tools = []agent.Tool{durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "approval", Description: "Wait for the host's approval signal"},
		Version:    "approval-v1",
		OutputSchema: json.RawMessage(`{
			"type":"object","required":["approved"],
			"properties":{"approved":{"type":"boolean"}}
		}`),
		Run: func(ctx context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`"requested"`), Signals: []string{"decision"},
				}}, nil
			}
			if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
					return durabletool.ToolExecution{}, ctx.Err()
				}
			}
			var approved bool
			if err := json.Unmarshal(call.Wake.Value, &approved); err != nil {
				return durabletool.ToolExecution{}, err
			}
			value, err := json.Marshal(map[string]bool{"approved": approved})
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output:           []agent.Block{{Type: "text", Text: fmt.Sprintf("Approved: %t", approved)}},
				StructuredOutput: value,
			}}, err
		},
		Cancel: func(_ context.Context, call durabletool.ToolInvocation) error {
			if cleanups != nil {
				cleanups <- string(call.Checkpoint)
			}
			return nil
		},
	}}
	return config
}

func openApprovalWorkspace(t *testing.T, path string, cfg sdk.Config) *workspace.Workspace {
	t.Helper()
	w, err := workspace.Open(t.Context(), path, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

type approvalConversation struct {
	*workspace.Workspace
	resumes atomic.Int32
}

func (c *approvalConversation) ResumeSelection(ctx context.Context, selectionID uint64) error {
	c.resumes.Add(1)
	return c.Workspace.ResumeSelection(ctx, selectionID)
}

type selectionResumeConversation struct {
	sdk.Conversation
	sdk.SessionStatusProvider
	sdk.TaskController
	resume func(context.Context, uint64) error
}

func (c selectionResumeConversation) ResumeSelection(ctx context.Context, selectionID uint64) error {
	return c.resume(ctx, selectionID)
}

// Bubble Tea commands run asynchronously. Updates and View calls share the
// test goroutine, just as they share the program loop in the real frontend.
type durableTUI struct {
	t    *testing.T
	ctx  context.Context
	m    *model
	msgs chan tea.Msg
	seen []tea.Msg
}

func startDurableTUI(t *testing.T, c sdk.Conversation, initial ...agent.Message) *durableTUI {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	inbox := &inbox{ready: make(chan struct{}, 1)}
	t.Cleanup(c.Subscribe(func(event agent.Event) { inbox.post(event) }))
	m := newModel(ctx, c, inbox, initial, nil)
	ui := &durableTUI{t: t, ctx: ctx, m: m, msgs: make(chan tea.Msg, 16)}
	ui.send(tea.WindowSizeMsg{Width: 100, Height: 24})
	ui.run(m.Init())
	ui.until(func() bool { return m.statusReady })
	return ui
}

func (ui *durableTUI) run(cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	go func() {
		switch msg := cmd().(type) {
		case nil:
		case tea.BatchMsg:
			for _, next := range msg {
				ui.run(next)
			}
		default:
			select {
			case ui.msgs <- msg:
			case <-ui.ctx.Done():
			}
		}
	}()
}

func (ui *durableTUI) update(msg tea.Msg) tea.Cmd {
	if batch, ok := msg.(inboxBatch); ok {
		ui.seen = append(ui.seen, batch...)
	}
	_, cmd := ui.m.Update(msg)
	return cmd
}

func (ui *durableTUI) send(msg tea.Msg) { ui.run(ui.update(msg)) }

func (ui *durableTUI) until(ready func() bool) {
	ui.t.Helper()
	for !ready() {
		select {
		case msg := <-ui.msgs:
			ui.send(msg)
		case <-ui.ctx.Done():
			ui.t.Fatalf("timed out waiting for TUI state\n%s", ui.view())
		}
	}
}

func (ui *durableTUI) view() string { return ansi.Strip(ui.m.View().Content) }

func (ui *durableTUI) press(code rune) { ui.send(tea.KeyPressMsg(tea.Key{Code: code})) }

func (ui *durableTUI) submit(text string) {
	ui.m.editor.SetValue(text)
	ui.press(tea.KeyEnter)
}

func (ui *durableTUI) tasks() sdk.TaskList {
	ui.t.Helper()
	ui.submit("/tasks")
	ui.until(func() bool {
		return ui.m.panel != nil && ui.m.panel.tasks != nil && !ui.m.panel.tasks.loading
	})
	return ui.m.panel.tasks.list
}

func (ui *durableTUI) enterSignal(value string) tea.Cmd {
	ui.t.Helper()
	ui.press('s')
	ui.send(tea.PasteMsg{Content: "decision"})
	ui.press(tea.KeyEnter)
	ui.send(tea.PasteMsg{Content: value})
	return ui.update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
}

func (ui *durableTUI) wantParked() {
	ui.t.Helper()
	ui.until(func() bool {
		return ui.m.sessionStatus.Parked && ui.m.transcript.recovery != nil && !ui.m.busy()
	})
	if !strings.Contains(ui.view(), "durable · parked") || !ui.m.sessionStatus.HasPending ||
		slices.ContainsFunc(ui.m.transcript.rows, func(row transcriptRow) bool { return row.title == "Error" }) {
		ui.t.Fatalf("parked work shown as failure or hidden\n%s", ui.view())
	}
}

func (ui *durableTUI) observedError(want error) bool {
	return slices.ContainsFunc(ui.seen, func(msg tea.Msg) bool {
		switch msg := msg.(type) {
		case operationDone:
			return errors.Is(msg.err, want)
		case taskActionResult:
			return errors.Is(msg.err, want)
		}
		return false
	})
}

func TestDurableTUIApprovalAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "approval.sqlite")
	gate := make(chan struct{})
	cfg := approvalConfig(1, gate, nil)
	w := openApprovalWorkspace(t, path, cfg)
	first := startDurableTUI(t, w)
	first.submit("Check approval.")
	first.wantParked()
	if !first.observedError(sdk.ErrSessionParked) {
		t.Fatal("prompt did not report parked")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	convo := &approvalConversation{Workspace: openApprovalWorkspace(t, path, cfg)}
	initial := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "Startup prompt"}}}
	ui := startDurableTUI(t, convo, initial)
	ui.wantParked()
	for _, want := range []string{"Check approval.", "sleeping approval", "startup prompts paused"} {
		if !strings.Contains(ui.view(), want) {
			t.Fatalf("reopened view missing %q\n%s", want, ui.view())
		}
	}
	ui.press(tea.KeyEnter)
	if !ui.m.startupPaused || ui.m.busy() || len(ui.m.initial) != 1 || len(convo.Messages()) != 2 {
		t.Fatal("startup prompt was not held on pending work")
	}
	list := ui.tasks()
	if list.SelectionID != 1 || len(list.Tasks) != 1 || !strings.Contains(ui.view(), "c cancel task  a abort round") {
		t.Fatalf("tasks: %+v\n%s", list, ui.view())
	}
	ui.send(tea.WindowSizeMsg{Width: 22, Height: 24})
	for _, line := range strings.Split(ui.view(), "\n") {
		if ansi.StringWidth(line) > 22 {
			t.Fatalf("narrow view overflow: %q", line)
		}
	}
	if !strings.Contains(ui.view(), "durable · parked") {
		t.Fatalf("parked status was clipped at 22 columns\n%s", ui.view())
	}
	ui.send(tea.WindowSizeMsg{Width: 100, Height: 24})
	if cmd := ui.enterSignal("invalid"); cmd != nil || !strings.Contains(ui.view(), "Enter valid JSON") {
		t.Fatalf("invalid signal accepted\n%s", ui.view())
	}
	ui.m.panel.input.SetValue("true")
	ui.press(tea.KeyEnter)
	ui.until(func() bool {
		return convo.resumes.Load() == 1 && strings.Contains(ui.view(), "Signal delivered")
	})
	ui.run(ui.enterSignal("false"))
	ui.until(func() bool { return strings.Contains(ui.view(), "Duplicate signal") })
	if convo.resumes.Load() != 1 {
		t.Fatalf("duplicate signal started another resume: %d", convo.resumes.Load())
	}
	close(gate)
	ui.until(func() bool { return !ui.m.busy() && !ui.m.sessionStatus.HasPending })
	receipts, err := convo.DurableTools().ToolTasks(ui.ctx)
	if err != nil || len(receipts) != 1 || receipts[0].Result == nil ||
		string(receipts[0].Result.StructuredOutput) != `{"approved":true}` {
		t.Fatalf("receipts: %+v, %v", receipts, err)
	}
	ui.press(tea.KeyEsc)
	ui.m.tools = true
	ui.m.refresh()
	view := ui.view()
	for _, want := range []string{"Approved: true", "Approval checked.", "✓ approval"} {
		if count := strings.Count(view, want); count != 1 {
			t.Fatalf("%q appears %d times\n%s", want, count, view)
		}
	}
	if ui.m.sessionStatus.Parked || ui.m.transcript.recovery != nil || convo.resumes.Load() != 1 {
		t.Fatalf("settled session: %+v", ui.m.sessionStatus)
	}
	t.Logf("Rendered settled transcript\n%s", view)
}

func TestDurableTUIMissingBindingDiagnostic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.sqlite")
	cfg := approvalConfig(1, nil, nil)
	w := openApprovalWorkspace(t, path, cfg)
	if err := w.Prompt(t.Context(), "Check approval."); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Tools = nil
	ui := startDurableTUI(t, openApprovalWorkspace(t, path, cfg))
	ui.wantParked()
	ui.tasks()
	ui.run(ui.enterSignal("true"))
	ui.until(func() bool {
		return ui.m.panel.tasks.list.Tasks[0].IsError && !ui.m.sessionStatus.HasPending
	})
	ui.press(tea.KeyEnter)
	if !strings.Contains(ui.view(), "declared implementation of tool \"approval\" is unavailable") {
		t.Fatalf("missing binding diagnostic\n%s", ui.view())
	}
}

func TestDurableTUIStaleTaskControlsWithIdenticalIDs(t *testing.T) {
	for _, action := range []string{"signal", "cancel", "abort"} {
		t.Run(action, func(t *testing.T) {
			dir := t.TempDir()
			cfg := approvalConfig(1, nil, nil)
			pathB := filepath.Join(dir, "b.sqlite")
			b := openApprovalWorkspace(t, pathB, cfg)
			if err := b.Prompt(t.Context(), "B"); !errors.Is(err, sdk.ErrSessionParked) {
				t.Fatal(err)
			}
			before, err := b.Tasks(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			w := openApprovalWorkspace(t, filepath.Join(dir, "a.sqlite"), cfg)
			if err := w.Prompt(t.Context(), "A"); !errors.Is(err, sdk.ErrSessionParked) {
				t.Fatal(err)
			}
			ui := startDurableTUI(t, w)
			stale := ui.tasks()
			if stale.SelectionID != 1 || stale.Tasks[0].TaskID != before.Tasks[0].TaskID {
				t.Fatalf("expected colliding IDs: %+v and %+v", stale, before)
			}
			var cmd tea.Cmd
			switch action {
			case "signal":
				cmd = ui.enterSignal("false")
			case "cancel":
				cmd = ui.update(tea.KeyPressMsg(tea.Key{Code: 'c'}))
			case "abort":
				ui.press('a')
				cmd = ui.update(tea.KeyPressMsg(tea.Key{Code: 'y'}))
			}
			if cmd == nil {
				t.Fatal("old panel did not record a task action")
			}
			// Switch the real workspace before the captured UI command runs.
			if err := w.Switch(t.Context(), pathB); err != nil {
				t.Fatal(err)
			}
			ui.run(cmd)
			ui.until(func() bool {
				return ui.observedError(sdk.ErrSelectionChanged) && ui.m.sessionStatus.SelectionID == 2
			})
			after, err := w.Tasks(t.Context())
			if err != nil || after.SelectionID != 2 || !reflect.DeepEqual(after.Tasks, before.Tasks) ||
				!ui.m.sessionStatus.Parked || ui.m.panel != nil {
				t.Fatalf("B or its panel changed: %+v, %v\n%s", after, err, ui.view())
			}
			got, err := w.SignalTask(t.Context(), after.SelectionID, after.Tasks[0].TaskID, "decision", json.RawMessage("true"))
			if err != nil || got != sdk.TaskSignalDelivered {
				t.Fatalf("B had a stale signal or cancel: %q, %v", got, err)
			}
		})
	}
}

func TestDurableTUIRejectsResumeAfterSignalAndSessionSwitch(t *testing.T) {
	dir := t.TempDir()
	cfg := approvalConfig(1, nil, nil)
	pathB := filepath.Join(dir, "b.sqlite")
	b := openApprovalWorkspace(t, pathB, cfg)
	if err := b.Prompt(t.Context(), "Approval in B"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	listB, err := b.Tasks(t.Context())
	if err != nil || len(listB.Tasks) != 1 {
		t.Fatalf("tasks in B: %+v, %v", listB, err)
	}
	// Make B runnable so a mistaken Resume would leave a receipt and answer.
	if result, err := b.SignalTask(t.Context(), listB.SelectionID, listB.Tasks[0].TaskID, "decision", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal in B: %q, %v", result, err)
	}
	messagesB := b.Messages()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	w := openApprovalWorkspace(t, filepath.Join(dir, "a.sqlite"), cfg)
	if err := w.Prompt(t.Context(), "Approval in A"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	requested := make(chan uint64, 1)
	admit := make(chan struct{})
	convo := selectionResumeConversation{
		Conversation: w, SessionStatusProvider: w, TaskController: w,
		resume: func(ctx context.Context, selectionID uint64) error {
			requested <- selectionID
			select {
			case <-admit:
				return w.ResumeSelection(ctx, selectionID)
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	ui := startDurableTUI(t, convo)
	listA := ui.tasks()
	ui.run(ui.enterSignal("false"))
	ui.until(func() bool { return ui.m.op.cancel != nil })
	select {
	case got := <-requested:
		if got != listA.SelectionID || !strings.Contains(ui.view(), "Signal delivered") {
			t.Fatalf("resume requested selection %d, want %d\n%s", got, listA.SelectionID, ui.view())
		}
	case <-ui.ctx.Done():
		t.Fatal(ui.ctx.Err())
	}
	if status, err := w.SessionStatus(ui.ctx); err != nil || !status.HasPending || status.Parked {
		t.Fatalf("A was not signaled before resume: %+v, %v", status, err)
	}
	if err := w.Switch(ui.ctx, pathB); err != nil {
		t.Fatal(err)
	}
	close(admit)
	ui.until(func() bool {
		return ui.observedError(sdk.ErrSelectionChanged) && ui.m.sessionStatus.SelectionID == listA.SelectionID+1
	})
	view := ui.view()
	if !strings.Contains(view, "Session changed. Try again") || !strings.Contains(view, "Approval in B") ||
		strings.Contains(view, "Approval in A") || strings.Contains(view, sdk.ErrSelectionChanged.Error()) ||
		ui.m.panel != nil || ui.m.busy() ||
		slices.ContainsFunc(ui.m.transcript.rows, func(row transcriptRow) bool { return row.title == "Error" }) {
		t.Fatalf("unexpected view after rejected resume\n%s", view)
	}
	if status := ui.m.sessionStatus; !status.HasPending || status.Parked || !reflect.DeepEqual(w.Messages(), messagesB) {
		t.Fatalf("B's pending work changed: %+v, messages=%+v", status, w.Messages())
	}
}

func TestDurableTUICancellationScopes(t *testing.T) {
	cleanups := make(chan string, 2)
	cfg := approvalConfig(2, nil, cleanups)
	stream := cfg.Provider
	started := make(chan struct{})
	cfg.Provider = approvalProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		select {
		case <-started:
			return stream.Stream(ctx, req, emit)
		default:
			close(started)
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
	})
	convo := &approvalConversation{Workspace: openApprovalWorkspace(t, filepath.Join(t.TempDir(), "cancel.sqlite"), cfg)}
	ui := startDurableTUI(t, convo)
	ui.submit("Wait for two approvals.")
	ui.until(func() bool { return ui.m.activity == "Waiting for model" })
	select {
	case <-started:
	case <-ui.ctx.Done():
		t.Fatal(ui.ctx.Err())
	}
	ui.press(tea.KeyEsc)
	ui.until(func() bool { return strings.Contains(ui.view(), "Work saved for /resume") })
	if !ui.observedError(context.Canceled) || !ui.m.sessionStatus.HasPending || ui.m.busy() || len(cleanups) != 0 {
		t.Fatalf("stop waiting settled pending work\n%s", ui.view())
	}

	ui.submit("/resume")
	ui.wantParked()
	list := ui.tasks()
	if len(list.Tasks) != 2 {
		t.Fatalf("task list: %+v", list)
	}
	ui.press('c')
	ui.until(func() bool {
		return strings.Contains(ui.view(), "Cancellation requested") && !ui.m.panel.tasks.loading
	})
	ui.press(tea.KeyEsc)
	ui.submit("/resume")
	ui.until(func() bool { return convo.resumes.Load() == 2 })
	ui.wantParked()
	updated := ui.tasks()
	if updated.Tasks[0].Status != "canceled" || !updated.Tasks[0].IsError || updated.Tasks[1] != list.Tasks[1] ||
		len(cleanups) != 1 || <-cleanups != `"requested"` {
		t.Fatalf("single task cancellation affected its sibling: %+v", updated)
	}

	ui.press('a')
	if !strings.Contains(ui.view(), "Abort pending round?") || !strings.Contains(ui.view(), "runs tool cleanup") {
		t.Fatalf("abort confirmation\n%s", ui.view())
	}
	ui.press('y')
	ui.until(func() bool { return !ui.m.busy() && !ui.m.sessionStatus.HasPending })
	final, err := convo.Tasks(ui.ctx)
	if err != nil || final.Tasks[1].Status != "canceled" || len(cleanups) != 1 || <-cleanups != `"requested"` ||
		ui.m.sessionStatus.Parked || ui.m.transcript.recovery != nil || ui.m.panel != nil {
		t.Fatalf("abort did not settle the round: %+v, %v\n%s", final, err, ui.view())
	}
}

func TestDurableTUIStatusDiscardsLateSelectionAndRequest(t *testing.T) {
	m := newModel(t.Context(), &pendingPickerConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	m.statusRequest, m.sessionEpoch = 5, 1
	parked := sdk.SessionStatus{SelectionID: 1, Engine: "durable", HasPending: true, Parked: true}
	m.applySessionStatus(sessionStatusResult{request: 5, epoch: 1, status: parked})
	m.sessionChanging()
	newStatus := sdk.SessionStatus{SelectionID: 2, Engine: "durable", HasPending: true}
	m.applySessionStatus(sessionStatusResult{request: m.statusRequest, epoch: 2, status: newStatus})
	for _, result := range []sessionStatusResult{
		{request: 5, epoch: 1, status: parked},
		{request: m.statusRequest, epoch: 1, status: parked},
		{request: m.statusRequest, epoch: 2, status: parked},
		{request: 5, epoch: 2, status: sdk.SessionStatus{SelectionID: 2, Engine: "durable"}},
	} {
		m.applySessionStatus(result)
		if m.sessionStatus != newStatus || !strings.Contains(m.status(), "durable · pending") || strings.Contains(m.status(), "parked") {
			t.Fatalf("accepted stale status %+v, view: %s", result, m.status())
		}
	}
	// Even a result queued first loses to the branch event in its batch.
	m.Update(inboxBatch{
		sessionStatusResult{request: m.statusRequest, epoch: 2, status: newStatus, resume: true},
		agent.Event{Type: agent.EventBranchChanged},
	})
	if m.statusReady || m.op.cancel != nil {
		t.Fatal("the old selection was applied before a branch event in the same batch")
	}
}

func TestDurableTUIReplacesRecoveredAssistantAndToolRows(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	call := agent.Block{Type: "tool_call", ID: "approval-1", Name: "approval"}
	m.transcript.complete("call", agent.Message{Role: "assistant", Content: []agent.Block{call}})
	m.applySessionStatus(sessionStatusResult{status: sdk.SessionStatus{
		SelectionID: 1, Engine: "durable", HasPending: true,
		Progress: &sdk.SessionProgress{
			Assistant: &sdk.AssistantProgress{Interrupted: true, Message: agent.Message{
				Role: "assistant", Content: []agent.Block{{Type: "text", Text: "Draft answer"}},
			}},
			Tools: []sdk.ToolProgress{{
				CallID: call.ID, Name: call.Name, Status: "interrupted", Output: "Output tail", DroppedBytes: 15, DroppedLines: 2,
			}},
		},
	}})
	m.refresh()
	view := ansi.Strip(m.View().Content)
	for _, want := range []string{"Interrupted response", "Draft answer", "interrupted approval", "Output tail", "15 bytes, 2 lines"} {
		if strings.Count(view, want) != 1 {
			t.Fatalf("missing or duplicated %q\n%s", want, view)
		}
	}
	result := agent.Message{Role: "tool", ToolCallID: call.ID, Content: []agent.Block{{Type: "text", Text: "Receipt"}}}
	answer := agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "Final answer"}}}
	m.Update(inboxBatch{
		agent.Event{Type: agent.EventAgentStart},
		agent.Event{Type: agent.EventAgentAttemptStart},
		agent.Event{Type: agent.EventToolExecutionStart, Block: &call},
		agent.ToolEndEvent("receipt", call.Name, result),
		agent.Event{Type: agent.EventMessageEnd, EntryID: "receipt", Message: &result},
		agent.Event{Type: agent.EventMessageStart, Message: &answer},
		agent.Event{Type: agent.EventMessageEnd, EntryID: "answer", Message: &answer},
	})
	m.tools = true
	m.refresh()
	view = ansi.Strip(m.View().Content)
	if strings.Contains(view, "Draft answer") || strings.Contains(view, "Output tail") ||
		strings.Count(view, "✓ approval") != 1 || strings.Count(view, "Receipt") != 1 || strings.Count(view, "Final answer") != 1 {
		t.Fatalf("replay duplicated the restored transcript\n%s", view)
	}
}

func TestDurableTUIAbortConfirmationFencesPendingRound(t *testing.T) {
	ctx := t.Context()
	cleanups := make(chan string, 2)
	w := openApprovalWorkspace(t, filepath.Join(t.TempDir(), "rounds.sqlite"), approvalConfig(1, nil, cleanups))
	if err := w.Prompt(ctx, "A"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	ui := startDurableTUI(t, w)
	a := ui.tasks()
	ui.press('a')
	if ui.m.panel == nil || ui.m.panel.title != "Abort pending round?" {
		t.Fatalf("missing confirmation\n%s", ui.view())
	}
	if result, err := w.SignalTask(ctx, a.SelectionID, a.Tasks[0].TaskID, "decision", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal A: %s, %v", result, err)
	}
	if err := w.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Prompt(ctx, "B"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	b, err := w.Tasks(ctx)
	if err != nil || b.SelectionID != a.SelectionID || b.GenerationID == a.GenerationID {
		t.Fatalf("new round: %+v, %v", b, err)
	}
	ui.press('y')
	ui.until(func() bool {
		return ui.observedError(sdk.ErrGenerationChanged) && ui.m.sessionStatus.GenerationID == b.GenerationID
	})
	ui.wantParked()
	after, err := w.Tasks(ctx)
	if err != nil || !reflect.DeepEqual(after, b) || len(cleanups) != 0 ||
		!strings.Contains(ui.view(), "Pending round changed. Try again") {
		t.Fatalf("B changed: %+v, %v, cleanup=%d\n%s", after, err, len(cleanups), ui.view())
	}
}

func TestStaleAbortLeavesStartupAndTranscriptIntact(t *testing.T) {
	for _, err := range []error{sdk.ErrSelectionChanged, sdk.ErrGenerationChanged} {
		t.Run(err.Error(), func(t *testing.T) {
			w := openApprovalWorkspace(t, filepath.Join(t.TempDir(), "next.sqlite"), approvalConfig(1, nil, nil))
			initial := []agent.Message{{Role: "user", Content: []agent.Block{{Type: "text", Text: "startup"}}}}
			m := newModel(t.Context(), w, &inbox{}, initial, nil)
			m.startOperation(abortRound, func(context.Context) error { return err })
			m.transcript.startAssistant(agent.Message{Role: "assistant"})
			m.transcript.delta(agent.Block{Type: "text", Text: "new session response"})
			m.pending = []queuedPrompt{{draft: "new session draft"}}
			assistant, rows := m.transcript.assistant, slices.Clone(m.transcript.rows)
			m.finishOperation(fmt.Errorf("stale abort: %w", err))
			if m.startupPaused || !reflect.DeepEqual(m.initial, initial) || m.transcript.assistant != assistant ||
				!reflect.DeepEqual(m.transcript.rows, rows) || len(m.pending) != 1 || m.editor.Value() != "" {
				t.Fatalf("stale abort changed the new session: paused=%v initial=%+v pending=%+v rows=%+v", m.startupPaused, m.initial, m.pending, m.transcript.rows)
			}
		})
	}
}

type legacyTaskConversation struct {
	sdk.Conversation
	sdk.SessionStatusProvider
	sdk.TaskController
	sdk.Resumer
}

func TestDurableTUILegacyTaskHostRequiresExplicitResume(t *testing.T) {
	w := openApprovalWorkspace(t, filepath.Join(t.TempDir(), "legacy.sqlite"), approvalConfig(1, nil, nil))
	if err := w.Prompt(t.Context(), "approval"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatal(err)
	}
	ui := startDurableTUI(t, legacyTaskConversation{Conversation: w, SessionStatusProvider: w, TaskController: w, Resumer: w})
	list := ui.tasks()
	ui.run(ui.enterSignal("true"))
	ui.until(func() bool {
		return strings.Contains(ui.m.notice, "Use /resume to continue") && !ui.m.sessionStatus.Parked
	})
	if ui.m.busy() || !w.HasPending() || ui.m.sessionStatus.GenerationID != list.GenerationID {
		t.Fatalf("signal resumed a legacy host\n%s", ui.view())
	}
	ui.press(tea.KeyEscape)
	ui.submit("/resume")
	ui.until(func() bool { return !ui.m.busy() && !ui.m.sessionStatus.HasPending })
	if w.HasPending() || !strings.Contains(ui.view(), "Approval checked.") {
		t.Fatalf("explicit /resume did not settle approval\n%s", ui.view())
	}
}

type delayedCompactionStart struct {
	*durablesession.Session
	start chan agent.Event
}

func (c delayedCompactionStart) Subscribe(listener func(agent.Event)) func() {
	return c.Session.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventCompactionStart {
			c.start <- event
			return
		}
		listener(event)
	})
}

func TestDurableTUIResumesWithQueuedBackgroundCompaction(t *testing.T) {
	cfg := approvalConfig(1, nil, nil)
	cfg.AutoCompaction = sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1}
	approval := cfg.Provider
	summarizing, release := make(chan struct{}), make(chan struct{})
	cfg.Provider = approvalProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		switch {
		case req.System == "You summarize conversation history for continuity.":
			close(summarizing)
			select {
			case <-release:
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "Background summary."}}, Usage: agent.Usage{Input: 1}}, nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		case len(req.Messages) == 1:
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "Earlier response."}}}, nil
		default:
			return approval.Stream(ctx, req, emit)
		}
	})
	w, err := durablesession.Open(t.Context(), filepath.Join(t.TempDir(), "background.sqlite"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Prompt(t.Context(), "history"); err != nil {
		t.Fatal(err)
	}
	// Deliver the real start event after the foreground has parked so an
	// AgentEnd cannot accidentally clear a stuck background activity.
	convo := delayedCompactionStart{Session: w, start: make(chan agent.Event, 1)}
	ui := startDurableTUI(t, convo)
	ui.submit("park for approval")
	ui.wantParked()
	select {
	case <-summarizing:
	case <-ui.ctx.Done():
		t.Fatal(ui.ctx.Err())
	}
	hasEvent := func(kind agent.EventType) bool {
		return slices.ContainsFunc(ui.seen, func(msg tea.Msg) bool {
			event, ok := msg.(agent.Event)
			return ok && event.Type == kind && event.Background
		})
	}
	select {
	case start := <-convo.start:
		ui.m.inbox.post(start)
	case <-ui.ctx.Done():
		t.Fatal(ui.ctx.Err())
	}
	ui.until(func() bool { return hasEvent(agent.EventCompactionStart) })
	w.Controls().SetAutoCompaction(false)
	close(release)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		usage, err := w.CompactionUsage(ui.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if usage[cfg.Model].Input == 1 {
			break
		}
		select {
		case <-ticker.C:
		case <-ui.ctx.Done():
			t.Fatal(ui.ctx.Err())
		}
	}
	if hasEvent(agent.EventCompactionEnd) || strings.Contains(ui.view(), "Background summary.") || ui.m.busy() {
		t.Fatalf("background summary interfered with the parked generation\n%s", ui.view())
	}
	list, err := w.Tasks(ui.ctx)
	if err != nil || len(list.Tasks) != 1 {
		t.Fatalf("tasks: %+v, %v", list, err)
	}
	if result, err := w.SignalTask(ui.ctx, list.Tasks[0].TaskID, "decision", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal: %s, %v", result, err)
	}
	ui.submit("/resume")
	ui.until(func() bool {
		return hasEvent(agent.EventCompactionEnd) && !ui.m.busy() && !ui.m.sessionStatus.HasPending
	})
	if w.HasPending() || !strings.Contains(ui.view(), "Background summary.") {
		t.Fatalf("resume did not place the queued summary\n%s", ui.view())
	}
}

func TestBackgroundCompactionEndKeepsForegroundActivity(t *testing.T) {
	w := openApprovalWorkspace(t, filepath.Join(t.TempDir(), "activity.sqlite"), approvalConfig(1, nil, nil))
	m := newModel(t.Context(), w, &inbox{}, nil, nil)
	m.event(agent.Event{Type: agent.EventAgentStart})
	started := m.workStarted
	summary := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "Background summary."}}}
	m.event(agent.Event{
		Type: agent.EventCompactionEnd, Background: true, Message: &summary, EntryID: "summary", EstimatedTokensAfter: 32,
	})
	if m.activity != "Working" || m.workStarted != started || !m.busy() || m.contextUsed != 32 || len(m.transcript.rows) != 1 {
		t.Fatalf("foreground state changed: activity=%q context=%d rows=%+v", m.activity, m.contextUsed, m.transcript.rows)
	}
}
