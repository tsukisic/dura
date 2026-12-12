package durable

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrRuntimeFailed     = errors.New("durable: runtime storage failed")
	ErrClosed            = errors.New("durable: runtime closed")
	ErrRunning           = errors.New("durable: scheduler is already running")
	ErrNotFound          = errors.New("durable: record not found")
	ErrConflict          = errors.New("durable: key already used for a different request")
	ErrTaskDefinition    = errors.New("durable: task definition unavailable")
	ErrPhaseEnded        = errors.New("durable: phase already ended")
	ErrTransactionEnded  = errors.New("durable: transaction already ended")
	ErrDocumentRetired   = errors.New("durable: document retired")
	ErrDocumentVersion   = errors.New("durable: incompatible document version")
	ErrTaskCanceled      = errors.New("durable: task canceled")
	ErrInvalidSleep      = errors.New("durable: invalid sleep")
	ErrWaitCycle         = errors.New("durable: task wait cycle")
	ErrOwnerLocked       = errors.New("durable: database owner lock is held")
	ErrUnsupportedSchema = errors.New("durable: unsupported schema version")
)

// TaskID identifies a task in one database.
type TaskID int64

// RootConversationID is the identifier of the conversation every record
// belongs to unless a caller explicitly names another one.
const RootConversationID = "root"

// TaskStatus describes the current phase or outcome of a task.
type TaskStatus string

const (
	Pending    TaskStatus = "pending"
	Running    TaskStatus = "running"
	Waiting    TaskStatus = "waiting"
	Sleeping   TaskStatus = "sleeping"
	Completing TaskStatus = "completing"
	Completed  TaskStatus = "completed"
	Failed     TaskStatus = "failed"
	Canceled   TaskStatus = "canceled"
	Faulted    TaskStatus = "faulted"
	Orphaned   TaskStatus = "orphaned"
)

// Terminal reports whether the task has a durable final receipt.
func (s TaskStatus) Terminal() bool {
	switch s {
	case Completed, Failed, Canceled, Faulted, Orphaned:
		return true
	default:
		return false
	}
}

const liveTask = "status NOT IN ('completed', 'failed', 'canceled', 'faulted', 'orphaned')"

// Task is a detached snapshot of a stored task. A root task has Owner == 0.
type Task struct {
	ID              TaskID
	Owner           TaskID
	ConversationID  string
	Kind            string
	Version         int
	Input           json.RawMessage
	Status          TaskStatus
	Phase           string
	Checkpoint      json.RawMessage
	Wake            *Wake
	Result          json.RawMessage
	Error           string
	CancelRequested bool
	CancelReason    string
	Background      bool
	Restarts        int
}

// Wake describes the event that made a parked phase runnable. It is persisted
// with the reservation so recovery sees the same event.
type Wake struct {
	Reason   WakeReason      `json:"reason"`
	Signal   string          `json:"signal,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
	Children []TaskID        `json:"children,omitempty"`
	Tasks    []TaskID        `json:"tasks,omitempty"`
}

type WakeReason string

const (
	WakeTime     WakeReason = "time"
	WakeExpired  WakeReason = "expired"
	WakeSignal   WakeReason = "signal"
	WakeChildren WakeReason = "children"
	WakeTasks    WakeReason = "tasks"
	// WakeGate marks a pending task whose park must be re-evaluated. The
	// scheduler keeps its park and dispatches the real wake when a signal
	// arrives or its deadline expires.
	WakeGate WakeReason = "gate"
)

// WaitPolicy controls when a Tx.WaitTasks dependency becomes ready.
type WaitPolicy string

const (
	WaitAllSettled WaitPolicy = "allSettled"
	WaitAny        WaitPolicy = "any"
	WaitFailFast   WaitPolicy = "failFast"
)

// Submission names an exact version of a task definition. A nonempty Key
// deduplicates root submissions or children of the same parent. Child keys
// are required.
type Submission struct {
	Key            string
	ConversationID string
	Kind           string
	Version        int
	Input          any
	// Background is available for root submissions. The task and its subtree
	// are excluded from WaitForIdle and ordinary CancelAll.
	Background bool
}

// TaskDefinition specifies the first phase and the handlers for a stored
// task version. Phases are copied on registration.
type TaskDefinition struct {
	Kind         string
	Version      int
	InitialPhase string
	// Concurrent permits foreground phases to overlap other concurrent phases.
	Concurrent bool
	Phases     map[string]PhaseFunc
	// Abort handles a durable cancel request after the active phase returns
	// and the task's children settle. It sees the last phase and checkpoint.
	// It may run again after interruption and must commit a terminal outcome.
	// With a nil handler, cancellation records Canceled without cleanup.
	Abort PhaseFunc
	// OnFault runs when the scheduler records a fault (restart limit or an
	// unhandled phase error), possibly before owned children settle. Returning
	// an error rolls back that transaction.
	OnFault func(tx *Tx, task Task, reason string) error
	// OnTerminal runs after a terminal receipt is staged and owned children have
	// settled. Returning an error rolls back the transaction. The hook must not
	// advance the task or open another transaction.
	OnTerminal func(tx *Tx, task Task) error
}

// PhaseFunc runs outside the SQLite transaction. It must synchronously commit
// one transition before returning nil. Its context is canceled on shutdown.
type PhaseFunc func(context.Context, *TaskContext) error

type park struct {
	Children []TaskID   `json:"children,omitempty"`
	On       []TaskID   `json:"on,omitempty"`
	Policy   WaitPolicy `json:"policy,omitempty"`
	Until    time.Time  `json:"until,omitempty"`
	Signals  []string   `json:"signals,omitempty"`
}

func (p park) waitTargets() []TaskID {
	if p.Policy == "" {
		return p.Children
	}
	return p.On
}
