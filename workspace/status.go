package workspace

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gopi/sdk"
)

var _ sdk.SessionStatusProvider = (*Workspace)(nil)
var _ sdk.SelectionResumer = (*Workspace)(nil)
var _ sdk.TaskController = (*Workspace)(nil)

// The built-in backends each represent one fixed selection.
const backendSelectionID uint64 = 1

type selection struct {
	id      uint64
	engine  string
	current backend
}

func (w *Workspace) captureSelection() (selection, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return selection{}, ErrClosed
	}
	if w.reopening {
		return selection{}, sdk.ErrBusy
	}
	return selection{w.selectionID, w.engine, w.current}, nil
}

func (w *Workspace) checkSelection(id uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.selectionID != id {
		return sdk.ErrSelectionChanged
	}
	if w.reopening {
		return sdk.ErrBusy
	}
	return nil
}

func (w *Workspace) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	selected, err := w.captureSelection()
	if err != nil {
		return sdk.SessionStatus{}, err
	}
	status, err := selected.current.SessionStatus(ctx)
	if selectionErr := w.checkSelection(selected.id); selectionErr != nil {
		return sdk.SessionStatus{}, selectionErr
	}
	if err != nil {
		return sdk.SessionStatus{}, err
	}
	status.SelectionID, status.Engine = selected.id, selected.engine
	return status, nil
}

func (w *Workspace) ResumeSelection(ctx context.Context, selectionID uint64) error {
	return w.performSelected(ctx, &selectionID, func(ctx context.Context, current backend) error {
		return current.Resume(ctx)
	})
}

func (w *Workspace) Tasks(ctx context.Context) (sdk.TaskList, error) {
	selected, err := w.captureSelection()
	if err != nil {
		return sdk.TaskList{}, err
	}
	tasks, ok := selected.current.(sdk.TaskController)
	if !ok {
		if err := w.checkSelection(selected.id); err != nil {
			return sdk.TaskList{}, err
		}
		return sdk.TaskList{SelectionID: selected.id}, sdk.ErrTasksUnsupported
	}
	list, err := tasks.Tasks(ctx)
	if selectionErr := w.checkSelection(selected.id); selectionErr != nil {
		return sdk.TaskList{}, selectionErr
	}
	if err != nil {
		return sdk.TaskList{}, err
	}
	list.SelectionID = selected.id
	return list, nil
}

// Task writes share the transition lock with replacement and Close. They may
// run while a prompt is active, including while the target tool is running.
func (w *Workspace) withSelectedTasks(id uint64, run func(sdk.TaskController) error) error {
	w.control.Lock()
	defer w.control.Unlock()
	w.mu.Lock()
	switch {
	case w.closed:
		w.mu.Unlock()
		return ErrClosed
	case w.selectionID != id:
		w.mu.Unlock()
		return sdk.ErrSelectionChanged
	case w.active != nil && w.active.sessionTransition:
		w.mu.Unlock()
		return sdk.ErrBusy
	}
	current := w.current
	w.mu.Unlock()
	tasks, ok := current.(sdk.TaskController)
	if !ok {
		return sdk.ErrTasksUnsupported
	}
	return run(tasks)
}

func (w *Workspace) SignalTask(ctx context.Context, selectionID uint64, taskID int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error) {
	var result sdk.TaskSignalResult
	err := w.withSelectedTasks(selectionID, func(tasks sdk.TaskController) error {
		var err error
		result, err = tasks.SignalTask(ctx, backendSelectionID, taskID, key, value)
		return err
	})
	return result, err
}

func (w *Workspace) CancelTask(ctx context.Context, selectionID uint64, taskID int64) error {
	return w.withSelectedTasks(selectionID, func(tasks sdk.TaskController) error {
		return tasks.CancelTask(ctx, backendSelectionID, taskID)
	})
}

func (w *Workspace) AbortPending(ctx context.Context, selectionID uint64, generationID int64) error {
	return w.performSelected(ctx, &selectionID, func(ctx context.Context, current backend) error {
		tasks, ok := current.(sdk.TaskController)
		if !ok {
			return sdk.ErrTasksUnsupported
		}
		return tasks.AbortPending(ctx, backendSelectionID, generationID)
	})
}
