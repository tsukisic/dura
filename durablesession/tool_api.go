package durablesession

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/session"
)

// Options registers application-owned task definitions for durable tools.
type Options struct {
	Tasks []durable.TaskDefinition
}

// OpenWithOptions opens a durable session with application task definitions.
func OpenWithOptions(ctx context.Context, path string, cfg session.Config, opts Options) (*Session, error) {
	return openSession(ctx, cfg, opts, func() (*durable.Runtime, error) { return durable.Open(path) })
}

// OpenMemoryWithOptions opens an isolated in-memory durable session.
func OpenMemoryWithOptions(ctx context.Context, cfg session.Config, opts Options) (*Session, error) {
	return openSession(ctx, cfg, opts, durable.OpenMemory)
}

var _ durabletool.DurableTools = (*Session)(nil)

func decodeToolReceipt(task durable.Task) (durabletool.ToolReceipt, error) {
	if task.Kind != toolTaskKind {
		return durabletool.ToolReceipt{}, durable.ErrNotFound
	}
	var identity toolTaskIdentity
	if err := json.Unmarshal(task.Input, &identity); err != nil {
		return durabletool.ToolReceipt{}, err
	}
	receipt := durabletool.ToolReceipt{TaskID: task.ID, CallID: identity.CallID, Name: identity.Name, Status: task.Status}
	if len(task.Result) > 0 && string(task.Result) != "null" {
		var value toolTaskResult
		if err := json.Unmarshal(task.Result, &value); err != nil {
			return durabletool.ToolReceipt{}, err
		}
		receipt.Result, receipt.Diagnostic = &value.Result, value.Diagnostic
	} else if task.Status.Terminal() {
		receipt.Diagnostic = task.Error
	}
	return receipt, nil
}

// ToolTasks lists the current or most recent independent round in call order.
func (s *Session) ToolTasks(ctx context.Context) ([]durabletool.ToolReceipt, error) {
	var receipts []durabletool.ToolReceipt
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		ids := state.LastToolTasks
		if state.Active != 0 {
			task, err := tx.GetTask(state.Active)
			if err != nil {
				return err
			}
			if task.Phase == phaseToolTasks {
				var turn turnState
				if err := json.Unmarshal(task.Checkpoint, &turn); err != nil {
					return err
				}
				ids = turn.ToolTasks
			}
		}
		for _, id := range ids {
			child, err := tx.GetTask(id)
			if err != nil {
				return err
			}
			receipt, err := decodeToolReceipt(child)
			if err != nil {
				return err
			}
			receipts = append(receipts, receipt)
		}
		return nil
	})
	return receipts, err
}

// ToolReceipt reads any previously admitted session tool, including completed rounds.
func (s *Session) ToolReceipt(ctx context.Context, id durable.TaskID) (durabletool.ToolReceipt, error) {
	task, err := s.rt.GetTask(ctx, id)
	if err != nil {
		return durabletool.ToolReceipt{}, err
	}
	return decodeToolReceipt(task)
}

// SignalTool commits a wake value. It can be called before the tool parks.
func (s *Session) SignalTool(ctx context.Context, id durable.TaskID, key string, value json.RawMessage) (durable.SignalResult, error) {
	var result durable.SignalResult
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := tx.GetTask(id)
		switch {
		case errors.Is(err, durable.ErrNotFound):
			result = durable.SignalNotFound
			return nil
		case err != nil:
			return err
		case task.Kind != toolTaskKind:
			result = durable.SignalNotFound
			return nil
		}
		result, err = tx.Signal(id, key, value)
		return err
	})
	return result, err
}

// CancelTool durably requests cancellation for one call without canceling its
// siblings or the generation.
func (s *Session) CancelTool(ctx context.Context, id durable.TaskID) error {
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		if task.Kind != toolTaskKind {
			return durable.ErrNotFound
		}
		return tx.Cancel(id, "tool call canceled")
	})
}

// AbortPending settles a parked generation and runs its tools' cleanup.
func (s *Session) AbortPending(ctx context.Context) (err error) {
	op, id, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() { err = s.endOperation(op, end, err) }()
	if id == 0 {
		return nil
	}
	if err := s.markAborted(op.life, id); err != nil {
		return err
	}
	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	if err := s.drive(op, id); errors.Is(err, context.Canceled) && op.life.Err() == nil {
		return nil
	} else {
		return err
	}
}

func cancelRound(tx *durable.Tx, task durable.Task) error {
	if task.Phase != phaseToolTasks {
		return nil
	}
	var turn turnState
	if err := json.Unmarshal(task.Checkpoint, &turn); err != nil {
		return err
	}
	for _, id := range turn.ToolTasks {
		if err := tx.Cancel(id, context.Canceled.Error()); err != nil {
			return err
		}
	}
	return nil
}
