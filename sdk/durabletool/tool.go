// Package durabletool defines optional, resumable tools for durable conversations.
package durabletool

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

// ErrSessionParked means the active generation has no runnable work. Signal a
// tool or wait for its deadline, then call Resume to drive the generation.
var ErrSessionParked = sdk.ErrSessionParked

var ErrDurableToolRequiresSession = errors.New("tool requires a durable session")

// DurableTool extends the ordinary catalog with resumable execution. The
// optional ToolCanceler handles cleanup of previously parked work.
type DurableTool interface {
	agent.Tool
	ExecuteDurable(context.Context, ToolInvocation) (ToolExecution, error)
	StructuredOutputSchema() json.RawMessage
}

type ToolCanceler interface {
	CancelDurable(context.Context, ToolInvocation) error
}

// ToolRegistration adapts Go callbacks to the session's tool catalog.
type ToolRegistration struct {
	Definition   agent.ToolSpec
	OutputSchema json.RawMessage
	Replay       durable.ReplayPolicy
	Version      string
	Run          func(context.Context, ToolInvocation) (ToolExecution, error)
	Cancel       func(context.Context, ToolInvocation) error
}

func (t ToolRegistration) Spec() agent.ToolSpec                    { return t.Definition }
func (t ToolRegistration) StructuredOutputSchema() json.RawMessage { return t.OutputSchema }
func (t ToolRegistration) DurableToolVersion() string              { return t.Version }
func (t ToolRegistration) ReplayPolicy() durable.ReplayPolicy {
	if t.Replay == "" {
		return durable.ReplayUnsafe
	}
	return t.Replay
}
func (t ToolRegistration) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, ErrDurableToolRequiresSession
}
func (t ToolRegistration) ExecuteDurable(ctx context.Context, invocation ToolInvocation) (ToolExecution, error) {
	if t.Run == nil {
		return ToolExecution{}, errors.New("durable tool requires an execute callback")
	}
	return t.Run(ctx, invocation)
}
func (t ToolRegistration) CancelDurable(ctx context.Context, invocation ToolInvocation) error {
	if t.Cancel == nil {
		return nil
	}
	return t.Cancel(ctx, invocation)
}

// ToolInvocation carries the last committed park and its wake. IntentID stays
// the same across recovery of an invocation and changes on each new wake.
type ToolInvocation struct {
	TaskID     durable.TaskID
	CallID     string
	IntentID   string
	Arguments  json.RawMessage
	Checkpoint json.RawMessage
	Wake       *durable.Wake
	Progress   func(string)
	// SubmitChild admits keyed work owned by this invocation's task. The
	// caller registers its definitions in durablesession.Options.Tasks.
	SubmitChild func(context.Context, durable.Submission) (durable.TaskID, error)
}

// ToolExecution holds exactly one of a result or a park.
type ToolExecution struct {
	Result *ToolResult
	Park   *ToolPark
}

// ToolPark sleeps until a deadline or a signal, or waits on owned tasks.
// A wait defaults to allSettled.
type ToolPark struct {
	Checkpoint json.RawMessage
	Until      time.Time
	Signals    []string
	On         []durable.TaskID
	Policy     durable.WaitPolicy
}

// ToolResult keeps model content and program values separate.
type ToolResult struct {
	Output           []agent.Block   `json:"output,omitempty"`
	StructuredOutput json.RawMessage `json:"structuredOutput,omitempty"`
	IsError          bool            `json:"isError,omitempty"`
	Details          json.RawMessage `json:"details,omitempty"`
	Control          ToolControl     `json:"control,omitzero"`
}

type ToolControl struct {
	Terminate bool    `json:"terminate,omitempty"`
	Handoff   *string `json:"handoff,omitempty"`
}

// ToolReceipt is the program-facing snapshot of an admitted call, including
// a validated result once available. A diagnostic may accompany a successful
// model result when the structured output violates its declaration.
type ToolReceipt struct {
	TaskID     durable.TaskID     `json:"taskId"`
	CallID     string             `json:"callId"`
	Name       string             `json:"name"`
	Status     durable.TaskStatus `json:"status"`
	Result     *ToolResult        `json:"result,omitempty"`
	Diagnostic string             `json:"diagnostic,omitempty"`
}

// DurableTools provides the controls for a durable conversation. Signals and
// cancellation are committed independently of Resume.
type DurableTools interface {
	// ToolTasks lists calls admitted in the current or last independent round.
	ToolTasks(context.Context) ([]ToolReceipt, error)
	ToolReceipt(context.Context, durable.TaskID) (ToolReceipt, error)
	SignalTool(context.Context, durable.TaskID, string, json.RawMessage) (durable.SignalResult, error)
	CancelTool(context.Context, durable.TaskID) error
	AbortPending(context.Context) error
}
