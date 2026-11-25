// Package transcript defines saved conversation entries and projects their model context.
package transcript

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/tsukisic/gopi/agent"
)

type EntryType string

const (
	EntryMessage       EntryType = "message"
	EntryCompaction    EntryType = "compaction"
	EntryBranch        EntryType = "branch"
	EntryBranchSummary EntryType = "branch_summary"
)

// Entry is an immutable node in the transcript tree. A branch entry selects
// ParentID as the ancestry for subsequent entries.
type Entry struct {
	ToolState     json.RawMessage    `json:"toolState,omitempty"`
	ToolPreview   json.RawMessage    `json:"toolPreview,omitempty"`
	ID            string             `json:"id"`
	ParentID      string             `json:"parentId,omitempty"`
	Type          EntryType          `json:"type"`
	Time          time.Time          `json:"time"`
	Model         string             `json:"model,omitempty"` // selected model and effort at this node
	Message       *agent.Message     `json:"message,omitempty"`
	StopReason    string             `json:"stopReason,omitempty"`
	Usage         *agent.Usage       `json:"usage,omitempty"`
	ModelUsage    []agent.ModelUsage `json:"modelUsage,omitempty"`
	Compaction    *Compaction        `json:"compaction,omitempty"`
	BranchSummary *BranchSummary     `json:"branchSummary,omitempty"`
	Context       *BranchContext     `json:"context,omitempty"`
}

// BranchContext selects an explicit model context at a branch entry. It lets
// imported transcripts retain source history whose context differs from its
// append order. An empty Messages slice selects an empty context.
type BranchContext struct {
	Messages []ContextMessage `json:"messages"`
}

// ContextMessage attributes a projected message to its transcript entry.
type ContextMessage struct {
	EntryID string        `json:"entryId"`
	Message agent.Message `json:"message"`
	Summary bool          `json:"summary,omitempty"`
}

// Clone returns an independent copy of the selected model context.
func (ctx *BranchContext) Clone() *BranchContext {
	if ctx == nil {
		return nil
	}
	messages := slices.Clone(ctx.Messages)
	for i := range messages {
		messages[i].Message = CloneMessage(messages[i].Message)
	}
	return &BranchContext{Messages: messages}
}

// Compaction replaces the history before FirstKeptID with Summary in the model context.
type Compaction struct {
	Summary     string `json:"summary"`
	FirstKeptID string `json:"firstKeptId,omitempty"`
}

// ErrStoreConflict reports that another session advanced the store.
var ErrStoreConflict = errors.New("session store was advanced by another writer")

// MessageEntry separates tool state from model-facing tool output.
func MessageEntry(message agent.Message) Entry {
	entry := Entry{Type: EntryMessage, Message: &message}
	if message.Role == "tool" {
		message.Content, entry.ToolPreview = agent.TakeToolPreview(message.Content)
		if !message.IsError {
			message.Content, entry.ToolState = agent.TakeToolState(message.Content)
		}
	}
	return entry
}

// ToolEndEvent publishes a result and its local presentation separately.
func (entry Entry) ToolEndEvent(name string) agent.Event {
	event := agent.ToolEndEvent(entry.ID, name, *entry.Message)
	event.ToolPreview = entry.ToolPreview
	return event
}

// CloneEntry returns an independent copy of an entry.
func CloneEntry(entry Entry) Entry {
	entry.ToolState = slices.Clone(entry.ToolState)
	entry.ToolPreview = slices.Clone(entry.ToolPreview)
	entry.Context = entry.Context.Clone()
	if entry.Message != nil {
		message := CloneMessage(*entry.Message)
		entry.Message = &message
	}
	if entry.Compaction != nil {
		compaction := *entry.Compaction
		entry.Compaction = &compaction
	}
	if entry.BranchSummary != nil {
		summary := *entry.BranchSummary
		entry.BranchSummary = &summary
	}
	if entry.Usage != nil {
		usage := *entry.Usage
		entry.Usage = &usage
	}
	entry.ModelUsage = agent.CloneModelUsage(entry.ModelUsage)
	return entry
}

// ProjectMessage maps a saved entry to a model-visible message.
func ProjectMessage(message agent.Message) (agent.Message, bool) {
	if message.Role == "custom" {
		message.Role = "user"
	}
	return projectBashMessage(message)
}

// CloneEntries copies entries in append order, including their payloads.
func CloneEntries(entries []Entry) []Entry {
	cloned := make([]Entry, len(entries))
	for i, entry := range entries {
		cloned[i] = CloneEntry(entry)
	}
	return cloned
}

func textMessage(role, text string) agent.Message {
	return agent.Message{Role: role, Content: []agent.Block{{Type: "text", Text: text}}}
}
