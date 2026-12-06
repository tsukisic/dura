package tui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/dura/sdk"
)

const abortRound = "Aborting round"

type taskPanel struct {
	controller sdk.TaskController
	list       sdk.TaskList
	epoch      uint64
	loading    bool
	writing    bool
}

type taskListResult struct {
	panel *taskPanel
	list  sdk.TaskList
	err   error
}

type taskActionResult struct {
	panel  *taskPanel
	taskID int64
	signal sdk.TaskSignalResult
	cancel bool
	err    error
}

type directTaskAdapter struct {
	direct sdk.DirectTaskController
}

func (a directTaskAdapter) Tasks(ctx context.Context) (sdk.TaskList, error) {
	return a.direct.Tasks(ctx)
}

func (a directTaskAdapter) SignalTask(ctx context.Context, _ uint64, taskID int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error) {
	return a.direct.SignalTask(ctx, taskID, key, value)
}

func (a directTaskAdapter) CancelTask(ctx context.Context, _ uint64, taskID int64) error {
	return a.direct.CancelTask(ctx, taskID)
}

func (a directTaskAdapter) AbortPending(ctx context.Context, _ uint64, generationID int64) error {
	return a.direct.AbortPending(ctx, generationID)
}

func resolveTaskController(convo sdk.Conversation) (sdk.TaskController, bool) {
	if controller, ok := convo.(sdk.TaskController); ok {
		return controller, true
	}
	if direct, ok := convo.(sdk.DirectTaskController); ok {
		return directTaskAdapter{direct: direct}, true
	}
	return nil, false
}

func (m *model) openTasks() tea.Cmd {
	controller, ok := resolveTaskController(m.convo)
	if !ok {
		m.taskControlNotice(sdk.ErrTasksUnsupported)
		return nil
	}
	if m.hostCancel != nil {
		m.taskControlNotice(sdk.ErrBusy)
		return nil
	}
	tasks := &taskPanel{controller: controller, epoch: m.sessionEpoch}
	m.openPanel(&panel{title: "Tasks", details: []string{"Loading…"}, tasks: tasks, keyHint: "Esc back"})
	return m.readTasks(tasks)
}

func (m *model) readTasks(tasks *taskPanel) tea.Cmd {
	tasks.loading = true
	return func() tea.Msg {
		list, err := tasks.controller.Tasks(m.ctx)
		m.inbox.post(taskListResult{tasks, list, err})
		return nil
	}
}

func (m *model) showingTasks(tasks *taskPanel) bool {
	return m.panel != nil && m.panel.tasks == tasks
}

func (m *model) applyTaskList(result taskListResult) {
	tasks := result.panel
	if !m.showingTasks(tasks) || tasks.epoch != m.sessionEpoch {
		return
	}
	tasks.loading = false
	if result.err != nil {
		m.panel = nil
		m.layout()
		if !m.taskControlNotice(result.err) {
			m.notice = "Could not read tasks: " + result.err.Error()
		}
		return
	}
	if result.list.SelectionID < m.selectionID {
		m.panel = nil
		m.layout()
		m.taskControlNotice(sdk.ErrSelectionChanged)
		return
	}
	m.selectionID = result.list.SelectionID
	selected := int64(0)
	if m.panel.index < len(tasks.list.Tasks) {
		selected = tasks.list.Tasks[m.panel.index].TaskID
	}
	tasks.list = result.list
	m.showTasks(tasks, selected)
}

func (m *model) showTasks(tasks *taskPanel, selected int64) {
	p := &panel{title: "Tasks", tasks: tasks, keyHint: "s signal  c cancel task  a abort round  Enter details  r refresh  Esc back"}
	if len(tasks.list.Tasks) == 0 {
		p.details = []string{"No tool tasks"}
		p.keyHint = "a abort round  r refresh  Esc back"
	}
	for i, task := range tasks.list.Tasks {
		if task.TaskID == selected {
			p.index = i
		}
		p.items = append(p.items, panelItem{
			label: taskSummary(task),
			action: func() tea.Cmd {
				m.showTaskDetails(tasks, task)
				return nil
			},
		})
	}
	p.key = func(key string) (tea.Cmd, bool) {
		switch key {
		case "s", "c", "a", "r":
		default:
			return nil, false
		}
		if tasks.loading || tasks.writing {
			return nil, true
		}
		switch key {
		case "a":
			m.confirmAbortRound(tasks)
			return nil, true
		case "r":
			return m.readTasks(tasks), true
		}
		if len(tasks.list.Tasks) == 0 {
			return nil, true
		}
		task := tasks.list.Tasks[p.index]
		if key == "c" {
			return m.cancelTask(tasks, task.TaskID), true
		}
		m.taskSignalKey(tasks, task)
		return nil, true
	}
	m.openPanel(p)
}

func taskSummary(task sdk.TaskInfo) string {
	result := ""
	switch {
	case task.IsError:
		result = "  error result"
	case task.HasResult:
		result = "  result saved"
	}
	return singleLine(fmt.Sprintf("#%d  %s  %s%s  %s", task.TaskID, task.Name, task.Status, result, task.Diagnostic))
}

func (m *model) showTaskDetails(tasks *taskPanel, task sdk.TaskInfo) {
	p := &panel{
		title:   taskSummary(sdk.TaskInfo{TaskID: task.TaskID, Name: task.Name, Status: task.Status, HasResult: task.HasResult, IsError: task.IsError}),
		tasks:   tasks,
		keyHint: "↑/↓ scroll  Esc back",
		back:    func() { m.showTasks(tasks, task.TaskID) },
	}
	if task.Diagnostic != "" {
		for _, line := range wrapText(task.Diagnostic, max(1, m.width-2), m.colors.text) {
			p.items = append(p.items, panelItem{label: line})
		}
	}
	m.openPanel(p)
}

func (m *model) taskSignalKey(tasks *taskPanel, task sdk.TaskInfo) {
	p := m.taskInput(tasks, task, "Signal key")
	p.submitText = func(input string) tea.Cmd {
		key := strings.TrimSpace(input)
		if key == "" {
			m.notice = "Enter a signal key"
			return nil
		}
		m.taskSignalValue(tasks, task, key)
		return nil
	}
	m.openPanel(p)
}

func (m *model) taskSignalValue(tasks *taskPanel, task sdk.TaskInfo, key string) {
	p := m.taskInput(tasks, task, "JSON value")
	p.back = func() { m.taskSignalKey(tasks, task) }
	p.submitText = func(input string) tea.Cmd {
		value := json.RawMessage(input)
		if !json.Valid(value) {
			m.notice = "Enter valid JSON (e.g. true, 42, or \"yes\")"
			return nil
		}
		m.showTasks(tasks, task.TaskID)
		tasks.writing = true
		selection := tasks.list.SelectionID
		return func() tea.Msg {
			result, err := tasks.controller.SignalTask(m.ctx, selection, task.TaskID, key, value)
			m.inbox.post(taskActionResult{panel: tasks, taskID: task.TaskID, signal: result, err: err})
			return nil
		}
	}
	m.notice = ""
	m.openPanel(p)
}

func (m *model) taskInput(tasks *taskPanel, task sdk.TaskInfo, placeholder string) *panel {
	input := newPanelInput(placeholder)
	return &panel{
		title:   fmt.Sprintf("Signal #%d  %s", task.TaskID, singleLine(task.Name)),
		tasks:   tasks,
		input:   &input,
		back:    func() { m.showTasks(tasks, task.TaskID) },
		keyHint: "Enter continue  Esc back",
	}
}

func (m *model) cancelTask(tasks *taskPanel, taskID int64) tea.Cmd {
	tasks.writing = true
	selection := tasks.list.SelectionID
	return func() tea.Msg {
		err := tasks.controller.CancelTask(m.ctx, selection, taskID)
		m.inbox.post(taskActionResult{panel: tasks, taskID: taskID, cancel: true, err: err})
		return nil
	}
}

func (m *model) confirmAbortRound(tasks *taskPanel) {
	if m.busy() || m.hostCancel != nil {
		m.notice = "Wait for current work before aborting the round"
		return
	}
	generation := tasks.list.GenerationID
	if generation == 0 {
		m.notice = "No pending round to abort"
		return
	}
	selection := tasks.list.SelectionID
	p := &panel{
		title: "Abort pending round?", tasks: tasks,
		details: []string{"Cancels the entire round and runs tool cleanup."},
		keyHint: "y abort round  Esc back",
		back:    func() { m.showTasks(tasks, 0) },
	}
	p.key = func(key string) (tea.Cmd, bool) {
		if key != "y" {
			return nil, false
		}
		if m.busy() || m.hostCancel != nil {
			m.taskControlNotice(sdk.ErrBusy)
			return nil, true
		}
		m.panel = nil
		return m.startOperation(abortRound, func(ctx context.Context) error {
			return tasks.controller.AbortPending(ctx, selection, generation)
		}), true
	}
	m.openPanel(p)
}

func (m *model) finishTaskAction(result taskActionResult) tea.Cmd {
	tasks := result.panel
	tasks.writing = false
	if tasks.epoch != m.sessionEpoch || tasks.list.SelectionID < m.selectionID {
		return nil
	}
	if result.err != nil {
		if !m.taskControlNotice(result.err) {
			m.notice = "Task action failed: " + result.err.Error()
		}
		if errors.Is(result.err, sdk.ErrSelectionChanged) {
			if m.showingTasks(tasks) {
				m.panel = nil
				m.layout()
			}
			return m.refreshSessionStatus(false)
		}
		return nil
	}
	if result.cancel {
		m.notice = fmt.Sprintf("Cancellation requested for #%d", result.taskID)
		if !m.busy() {
			m.notice += ". Use /resume to process"
		}
	} else {
		switch result.signal {
		case sdk.TaskSignalDelivered:
			m.notice = fmt.Sprintf("Signal delivered to #%d", result.taskID)
			if _, ok := m.convo.(sdk.SelectionResumer); !ok {
				m.notice += ". Use /resume to continue"
			} else if !m.busy() && m.hostCancel == nil && m.bash == nil {
				notice := m.notice
				cmd := m.resumeSelection(tasks.list.SelectionID)
				if cmd != nil {
					m.notice = notice
					return cmd
				}
			}
		case sdk.TaskSignalDuplicate:
			m.notice = fmt.Sprintf("Duplicate signal for #%d", result.taskID)
		case sdk.TaskSignalClosed:
			m.notice = fmt.Sprintf("Task #%d is closed", result.taskID)
		case sdk.TaskSignalNotFound:
			m.notice = fmt.Sprintf("Task #%d was not found", result.taskID)
		}
	}
	var list tea.Cmd
	if m.showingTasks(tasks) {
		list = m.readTasks(tasks)
	}
	return tea.Batch(list, m.refreshSessionStatus(false))
}
