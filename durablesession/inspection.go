package durablesession

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/transcript"
)

// InspectionSnapshot projects native session records without opening a writer.
type InspectionSnapshot struct {
	SchemaVersion int
	SessionID     string
	TraceID       string
	Conversations []durable.Conversation
	Entries       map[string][]transcript.Entry
	Submissions   []durable.TurnSubmission
	Tools         []InspectedTool
}

// InspectedTool is a ToolTask's identity, ownership and latest committed result.
type InspectedTool struct {
	TaskID         durable.TaskID     `json:"taskId"`
	GenerationID   durable.TaskID     `json:"generationId"`
	ConversationID string             `json:"conversationId"`
	StepID         string             `json:"stepId"`
	RequestID      string             `json:"requestId"`
	CallID         string             `json:"callId"`
	Name           string             `json:"name"`
	Status         durable.TaskStatus `json:"status"`
	Error          string             `json:"error,omitempty"`
	Result         *agent.Message     `json:"result,omitempty"`
	GateWaiting    bool               `json:"gateWaiting,omitempty"`
	GateDenied     bool               `json:"gateDenied,omitempty"`
}

// ReadInspectionSnapshot shows settled and in-flight work from the same SQLite
// snapshot, including child conversations that have no open Session instance.
func ReadInspectionSnapshot(ctx context.Context, path string) (InspectionSnapshot, error) {
	raw, err := durable.ReadRawSnapshot(ctx, path)
	if err != nil {
		return InspectionSnapshot{}, err
	}
	if raw.Uninitialized || len(raw.Conversations) == 0 {
		return InspectionSnapshot{}, fmt.Errorf("inspect: no initialized session at %q", path)
	}
	var state persistedState
	if doc, ok := raw.Document(stateDocument.Key); ok {
		if err := json.Unmarshal(doc.Value, &state); err != nil {
			return InspectionSnapshot{}, fmt.Errorf("decode session identity: %w", err)
		}
	}
	view := InspectionSnapshot{
		SchemaVersion: raw.SchemaVersion, SessionID: state.SessionID, TraceID: state.TraceID,
		Conversations: raw.Conversations, Entries: make(map[string][]transcript.Entry), Submissions: raw.Submissions,
	}
	for _, record := range raw.Entries {
		entry, err := decodeEntry(record)
		if err != nil {
			return InspectionSnapshot{}, err
		}
		view.Entries[record.ConversationID] = append(view.Entries[record.ConversationID], entry)
	}
	for _, task := range raw.Tasks {
		if task.Kind != toolTaskKind {
			continue
		}
		tool, err := projectInspectionTool(task)
		if err != nil {
			return InspectionSnapshot{}, fmt.Errorf("inspect tool task %d: %w", task.ID, err)
		}
		view.Tools = append(view.Tools, tool)
	}
	return view, nil
}

func projectInspectionTool(task durable.Task) (InspectedTool, error) {
	var input toolTaskIdentity
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return InspectedTool{}, err
	}
	tool := InspectedTool{
		TaskID: task.ID, GenerationID: task.Owner, ConversationID: task.ConversationID,
		StepID: toolEntryID(requestState{ID: input.RequestID}, input.Index), RequestID: input.RequestID,
		CallID: input.CallID, Name: input.Name, Status: task.Status, Error: task.Error,
	}
	if task.Phase == toolCallPhase && task.Status == durable.Sleeping {
		var point toolCheckpoint
		if err := json.Unmarshal(task.Checkpoint, &point); err != nil {
			return InspectedTool{}, err
		}
		tool.GateWaiting = point.WasGated
	}
	if len(task.Result) > 0 && string(task.Result) != "null" {
		var receipt toolTaskResult
		if err := json.Unmarshal(task.Result, &receipt); err != nil {
			return InspectedTool{}, err
		}
		tool.GateDenied = receipt.PreToolDenied
		entry := transcript.MessageEntry(toolResultMessage(input.CallID, receipt.Result))
		tool.Result = entry.Message
	}
	return tool, nil
}
