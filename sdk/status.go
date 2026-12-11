package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/tsukisic/dura/agent"
)

// ErrSessionParked means the active generation has no runnable work.
var ErrSessionParked = errors.New("durable session is parked")

// ErrSelectionChanged means a control referred to an earlier session selection.
var ErrSelectionChanged = errors.New("session selection changed")

// ErrGenerationChanged means a control referred to an earlier pending generation.
var ErrGenerationChanged = errors.New("pending generation changed")

// ErrTasksUnsupported means the selected session has no durable task controls.
var ErrTasksUnsupported = errors.New("session does not support task controls")

// SessionStatusProvider optionally exposes a snapshot of one session selection.
type SessionStatusProvider interface {
	SessionStatus(context.Context) (SessionStatus, error)
}

// SelectionResumer continues the selected session atomically, returning
// ErrSelectionChanged if the host switched selections before admission.
type SelectionResumer interface {
	ResumeSelection(ctx context.Context, selectionID uint64) error
}

type SessionStatus struct {
	SelectionID  uint64
	GenerationID int64  // Active generation task ID, or zero.
	Engine       string // "durable" for built-in durable sessions, or empty for custom conversations
	HasPending   bool
	Parked       bool
	Progress     *SessionProgress
}

// SessionProgress is a detached display snapshot for live or interrupted work.
type SessionProgress struct {
	Assistant *AssistantProgress
	Tools     []ToolProgress
	Retry     *RetryProgress
	// RunFailure records why the last turn stopped before it could continue.
	RunFailure *RunFailure
}

type RetryProgress struct {
	RequestID string
	Attempt   int
	RetryAt   time.Time
	Error     string
}

type RunFailure struct {
	Code        string
	Category    string
	Recoverable bool
	Message     string
}

type AssistantProgress struct {
	RequestID   string
	Attempt     int
	Interrupted bool
	Message     agent.Message
}

type ToolProgress struct {
	RequestID    string
	CallID       string
	Name         string
	Index        int
	TaskID       int64
	Status       string
	Output       string
	DroppedBytes int
	DroppedLines int
}

type TaskSignalResult string

const (
	TaskSignalDelivered TaskSignalResult = "delivered"
	TaskSignalDuplicate TaskSignalResult = "duplicate"
	TaskSignalClosed    TaskSignalResult = "closed"
	TaskSignalNotFound  TaskSignalResult = "not_found"
)

type TaskInfo struct {
	TaskID     int64
	CallID     string
	Name       string
	Status     string
	Diagnostic string
	HasResult  bool
	IsError    bool
}

type TaskList struct {
	SelectionID  uint64
	GenerationID int64 // Active generation task ID, or zero.
	Tasks        []TaskInfo
}

// TaskController optionally controls durable tasks on a session host that
// supports cross-session switching (such as workspace.Workspace). Pass the
// SelectionID from the snapshot that supplied the task. AbortPending also
// requires its GenerationID. SignalTask and CancelTask commit independently of Resume.
type TaskController interface {
	Tasks(ctx context.Context) (TaskList, error)
	SignalTask(ctx context.Context, selectionID uint64, taskID int64, key string, value json.RawMessage) (TaskSignalResult, error)
	CancelTask(ctx context.Context, selectionID uint64, taskID int64) error
	AbortPending(ctx context.Context, selectionID uint64, generationID int64) error
}

// DirectTaskController optionally controls durable tasks on a single
// non-switching session (such as *durablesession.Session embedded directly).
// AbortPending still requires the GenerationID from the snapshot to fence
// against aborting a newer round.
type DirectTaskController interface {
	Tasks(ctx context.Context) (TaskList, error)
	SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (TaskSignalResult, error)
	CancelTask(ctx context.Context, taskID int64) error
	AbortPending(ctx context.Context, generationID int64) error
}
