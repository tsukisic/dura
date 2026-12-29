package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

// Options registers application-owned task definitions and lifecycle hooks.
type Options struct {
	Tasks []durable.TaskDefinition
	// Owner supplies a pre-acquired exclusive OwnerHandle to be consumed by
	// OpenWithOptions / OpenWithOwner without re-acquiring .dura-owner.lock.
	Owner *durable.OwnerHandle
	// OnOpen runs after task definitions are registered and transcript state is restored,
	// immediately before the background scheduler starts.
	OnOpen func(*Session) error
	// Hooks attaches the 5-facet durable session hook middleware.
	Hooks HookMiddleware
	// Trace records whitelist-only execution and hook observability events.
	Trace *trace.Recorder
	// TestHook is an optional synchronization/fault-injection callback for tests.
	TestHook func(event string) error
	// Deprecated: Progress is held in memory. This option is ignored.
	ProgressFlushInterval time.Duration
	// ChildResolver lazily constructs a child conversation's Session view when
	// a phase executes for a non-root ConversationID.
	ChildResolver ChildResolver
	// SlotAcquire acquires a concurrency slot for child model/tool execution
	// phases and returns a release function invoked before the phase returns.
	SlotAcquire func(ctx context.Context) (release func(), err error)
	// OnChildSettleTx is invoked inside the settlement transaction when a child
	// conversation's submission reaches a terminal status.
	OnChildSettleTx func(tx *durable.Tx, sub durable.TurnSubmission, summary string) error
	// OnChildSettled is invoked after the settlement transaction commits for a
	// child conversation's submission. The callback must not block the writer
	// or open a runtime transaction.
	OnChildSettled func(sub durable.TurnSubmission, summary string)
	// MaxTurns bounds consecutive model turns for the root conversation.
	// Zero applies DefaultRootMaxTurns; negative disables the bound.
	MaxTurns int
	// DoomLoopThreshold stops a conversation after this many consecutive
	// identical all-error tool rounds. Zero applies DefaultDoomLoopThreshold;
	// negative disables the guard.
	DoomLoopThreshold int
}

// OpenWithOptions opens a durable session with application task definitions.
func OpenWithOptions(ctx context.Context, path string, cfg sdk.Config, opts Options) (*Session, error) {
	if opts.Owner != nil {
		return OpenWithOwner(ctx, opts.Owner, cfg, opts)
	}
	return openSession(ctx, path, cfg, opts, func() (*durable.Runtime, error) { return durable.Open(path) })
}

// OpenWithOwner opens a durable session consuming a pre-acquired OwnerHandle.
// If opening fails before durable.OpenWithOwner consumes the handle, owner
// remains unconsumed so the caller can safely call owner.Close().
func OpenWithOwner(ctx context.Context, owner *durable.OwnerHandle, cfg sdk.Config, opts Options) (*Session, error) {
	if owner == nil {
		return nil, errors.New("durable session requires a non-nil owner handle")
	}
	opts.Owner = nil
	return openSession(ctx, owner.Path(), cfg, opts, func() (*durable.Runtime, error) {
		return durable.OpenWithOwner(owner, durable.Options{})
	})
}

// OpenMemoryWithOptions opens an isolated in-memory durable session.
func OpenMemoryWithOptions(ctx context.Context, cfg sdk.Config, opts Options) (*Session, error) {
	return openSession(ctx, "", cfg, opts, durable.OpenMemory)
}

type legacyToolControls struct{ *Session }

var _ durabletool.DurableTools = legacyToolControls{}

// DurableTools provides the original receipt-based API for this session.
func (s *Session) DurableTools() durabletool.DurableTools { return legacyToolControls{s} }

func (s legacyToolControls) AbortPending(ctx context.Context) error {
	return s.abortPending(ctx, 0)
}

func (s *Session) Tasks(ctx context.Context) (sdk.TaskList, error) {
	receipts, generationID, err := s.toolTaskSnapshot(ctx)
	if err != nil {
		return sdk.TaskList{}, err
	}
	list := sdk.TaskList{GenerationID: generationID}
	for _, receipt := range receipts {
		list.Tasks = append(list.Tasks, sdk.TaskInfo{
			TaskID: int64(receipt.TaskID), CallID: receipt.CallID, Name: receipt.Name,
			Status: string(receipt.Status), Diagnostic: receipt.Diagnostic,
			HasResult: receipt.Result != nil, IsError: receipt.Result != nil && receipt.Result.IsError,
		})
	}
	return list, nil
}

func (s *Session) SignalTask(ctx context.Context, id int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error) {
	result, err := s.SignalTool(ctx, durable.TaskID(id), key, value)
	if err != nil {
		return "", err
	}
	return sdk.TaskSignalResult(result), nil
}

func (s *Session) CancelTask(ctx context.Context, id int64) error {
	return s.CancelTool(ctx, durable.TaskID(id))
}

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
	}
	if receipt.Diagnostic == "" && task.Status.Terminal() {
		receipt.Diagnostic = task.Error
	}
	return receipt, nil
}

// ToolTasks lists the current or most recent independent round in call order.
func (s *Session) ToolTasks(ctx context.Context) ([]durabletool.ToolReceipt, error) {
	receipts, _, err := s.toolTaskSnapshot(ctx)
	return receipts, err
}

func (s *Session) toolTaskSnapshot(ctx context.Context) ([]durabletool.ToolReceipt, int64, error) {
	var receipts []durabletool.ToolReceipt
	var generationID int64
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		ids := state.LastToolTasks
		if state.Active != 0 {
			task, err := tx.GetTask(state.Active)
			if err != nil {
				return err
			}
			if task.Kind == generationKind && !task.Status.Terminal() {
				generationID = int64(state.Active)
			}
			if task.Phase == phaseToolTasks {
				turn, err := decodeTurnCheckpoint(task, "")
				if err != nil {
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
	return receipts, generationID, err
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
		if task.Kind != toolTaskKind || task.ConversationID != s.conversationID() {
			return durable.ErrNotFound
		}
		return tx.Cancel(id, "tool call canceled")
	})
}

// AbortPending settles a parked generation and runs its tools' cleanup.
func (s *Session) AbortPending(ctx context.Context, generationID int64) error {
	if generationID <= 0 {
		return sdk.ErrGenerationChanged
	}
	return s.abortPending(ctx, durable.TaskID(generationID))
}

func (s *Session) abortPending(ctx context.Context, expectedGen durable.TaskID) (err error) {
	op, id, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() { err = s.endOperation(op, end, err) }()
	if expectedGen != 0 {
		if id != expectedGen {
			return sdk.ErrGenerationChanged
		}
		task, err := s.rt.GetTask(op.life, id)
		if err != nil {
			return err
		}
		if task.Kind != generationKind || task.Status.Terminal() {
			return sdk.ErrGenerationChanged
		}
	}
	if id == 0 {
		s.runSubagentAbortHooks(op.life)
		return nil
	}
	if err := s.markAborted(op.life, id); err != nil {
		return err
	}
	s.runSubagentAbortHooks(op.life)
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
	turn, err := decodeTurnCheckpoint(task, "")
	if err != nil {
		return err
	}
	for _, id := range turn.ToolTasks {
		if err := tx.Cancel(id, context.Canceled.Error()); err != nil {
			return err
		}
	}
	return nil
}
