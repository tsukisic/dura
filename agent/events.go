package agent

import "encoding/json"

// EventType identifies a conversation lifecycle or display event.
type EventType string

const (
	EventAgentStart         EventType = "agent_start"
	EventAgentEnd           EventType = "agent_end"
	EventTurnStart          EventType = "turn_start"
	EventTurnEnd            EventType = "turn_end"
	EventMessageStart       EventType = "message_start"
	EventMessageDelta       EventType = "message_delta"
	EventMessageEnd         EventType = "message_end"
	EventToolExecutionStart EventType = "tool_execution_start"
	EventToolExecutionDelta EventType = "tool_execution_delta"
	EventToolExecutionEnd   EventType = "tool_execution_end"
	EventCompactionStart    EventType = "compaction_start"
	EventCompactionEnd      EventType = "compaction_end"
	// Subagent lifecycle events report work that runs behind the foreground of
	// the session that spawned it.
	EventSubagentStart  EventType = "subagent_start"
	EventSubagentEnd    EventType = "subagent_end"
	EventBranchChanged  EventType = "branch_changed"
	EventAutoRetryStart EventType = "auto_retry_start"
	EventAutoRetryEnd   EventType = "auto_retry_end"
	// Attempt events delimit low-level runs within one active prompt.
	EventAgentAttemptStart        EventType = "agent_attempt_start"
	EventAgentAttemptEnd          EventType = "agent_attempt_end"
	EventSummaryRetryScheduled    EventType = "summarization_retry_scheduled"
	EventSummaryRetryAttemptStart EventType = "summarization_retry_attempt_start"
	EventSummaryRetryFinished     EventType = "summarization_retry_finished"
)

// Event can be rendered or transported independently of an execution engine.
// Block carries incremental model output. Message on EventMessageEnd carries
// the completed message. Error is set on failed operations and tool results.
type Event struct {
	Type        EventType       `json:"type"`
	EntryID     string          `json:"entryId,omitempty"`
	Message     *Message        `json:"message,omitempty"`
	Block       *Block          `json:"block,omitempty"`
	ToolCallID  string          `json:"toolCallId,omitempty"`
	ToolName    string          `json:"toolName,omitempty"`
	Output      string          `json:"output,omitempty"`
	ToolPreview json.RawMessage `json:"-"`
	StopReason  string          `json:"stopReason,omitempty"`
	Usage       *Usage          `json:"usage,omitempty"`
	// Subagent lifecycle fields: the spawned session id, a short display title,
	// and its working directory.
	SubagentID string `json:"subagentId,omitempty"`
	Title      string `json:"title,omitempty"`
	CWD        string `json:"cwd,omitempty"`
	// CostUSD is the cost of the model request this event reports, when known.
	// A nil amount means unknown; a present zero is a known free request.
	CostUSD              *float64 `json:"costUsd,omitempty"`
	Error                string   `json:"error,omitempty"`
	Reason               string   `json:"reason,omitempty"`
	Attempt              int      `json:"attempt,omitempty"`
	MaxAttempts          int      `json:"maxAttempts,omitempty"`
	DelayMS              int64    `json:"delayMs,omitempty"`
	Source               string   `json:"source,omitempty"`
	WillRetry            bool     `json:"willRetry,omitempty"`
	Background           bool     `json:"background,omitempty"`
	Aborted              bool     `json:"aborted,omitempty"`
	FirstKeptEntryID     string   `json:"firstKeptEntryId,omitempty"`
	TokensBefore         int      `json:"tokensBefore,omitempty"`
	EstimatedTokensAfter int      `json:"estimatedTokensAfter,omitempty"`
}

// ToolEndEvent describes a completed tool call. EntryID identifies the matching
// tool message, which may be published later in assistant call order.
func ToolEndEvent(entryID, name string, message Message) Event {
	event := Event{
		Type: EventToolExecutionEnd, EntryID: entryID, Message: &message,
		ToolCallID: message.ToolCallID, ToolName: name,
	}
	if message.IsError {
		for _, block := range message.Content {
			if block.Type == "text" && block.Text != "" {
				event.Error = block.Text
				break
			}
		}
	}
	return event
}
