package session

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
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
		messages[i].Message = cloneMessage(messages[i].Message)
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

// Store loads entries in append order and atomically appends an entry when
// previousID matches the most recent entry's ID. An empty previousID selects an
// empty store. A conflicting append returns ErrStoreConflict.
type Store interface {
	Load(context.Context) ([]Entry, error)
	Append(ctx context.Context, previousID string, entry Entry) error
}

type history struct {
	entries []Entry
	byID    map[string]int
}

// ValidateEntries checks an append-ordered transcript without opening a model session.
func ValidateEntries(ctx context.Context, entries []Entry) error {
	h := history{byID: make(map[string]int, len(entries))}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.add(entry); err != nil {
			return fmt.Errorf("load session entry %q: %w", entry.ID, err)
		}
	}
	return nil
}

func (h *history) head() string {
	if len(h.entries) == 0 {
		return ""
	}
	return h.entries[len(h.entries)-1].ID
}

func (h *history) validate(entry Entry) error {
	if entry.ID == "" {
		return errors.New("entry ID is empty")
	}
	if _, ok := h.byID[entry.ID]; ok {
		return fmt.Errorf("duplicate entry ID %q", entry.ID)
	}
	if entry.BranchSummary != nil && entry.Type != EntryBranchSummary {
		return errors.New("branch summary requires a branch summary entry")
	}
	if entry.ParentID != "" {
		if _, ok := h.byID[entry.ParentID]; !ok {
			return fmt.Errorf("unknown parent %q", entry.ParentID)
		}
	}
	if entry.Context != nil {
		if entry.Type != EntryBranch && entry.Type != EntryCompaction {
			return errors.New("explicit context requires a branch or compaction entry")
		}
		ancestors := make(map[string]bool)
		for id := entry.ParentID; id != ""; id = h.entries[h.byID[id]].ParentID {
			ancestors[id] = true
		}
		for _, message := range entry.Context.Messages {
			if message.EntryID != entry.ID && !ancestors[message.EntryID] {
				return fmt.Errorf("explicit context references non-ancestor entry %q", message.EntryID)
			}
		}
	}
	switch entry.Type {
	case EntryMessage:
		if entry.Message == nil || entry.Compaction != nil {
			return errors.New("invalid message entry")
		}
	case EntryCompaction:
		if entry.Message != nil || entry.Compaction == nil || entry.Compaction.Summary == "" {
			return errors.New("invalid compaction entry")
		}
		kept := entry.Compaction.FirstKeptID
		if kept != "" && entry.Context == nil {
			items := h.context(entry.ParentID)
			if slices.IndexFunc(items, func(item contextItem) bool { return item.entryID == kept }) < 0 {
				return fmt.Errorf("compaction retains unknown context entry %q", kept)
			}
		}
	case EntryBranch:
		if entry.Message != nil || entry.Compaction != nil {
			return errors.New("invalid branch entry")
		}
	case EntryBranchSummary:
		if entry.Message != nil || entry.Compaction != nil || entry.BranchSummary == nil || entry.BranchSummary.Summary == "" {
			return errors.New("invalid branch summary entry")
		}
	default:
		return fmt.Errorf("unknown entry type %q", entry.Type)
	}
	return nil
}

func (h *history) add(entry Entry) error {
	if err := h.validate(entry); err != nil {
		return err
	}
	h.record(entry)
	return nil
}

func (h *history) record(entry Entry) {
	h.byID[entry.ID] = len(h.entries)
	h.entries = append(h.entries, entry)
}

func (h *history) branch(head string) []Entry {
	var branch []Entry
	for head != "" {
		entry := h.entries[h.byID[head]]
		branch = append(branch, entry)
		head = entry.ParentID
	}
	slices.Reverse(branch)
	return branch
}

// BranchModel returns the last model selection on the ancestry of head.
// An empty result means the transcript has no selection for that branch.
func BranchModel(entries []Entry, head string) string {
	for i := len(entries) - 1; i >= 0 && head != ""; i-- {
		entry := entries[i]
		if entry.ID == head {
			if entry.Model != "" {
				return entry.Model
			}
			head = entry.ParentID
		}
	}
	return ""
}

// Branch returns the ancestry of head in root-to-tip order. An empty head
// selects the root before the first entry.
func Branch(entries []Entry, head string) ([]Entry, error) {
	var branch []Entry
	for i := len(entries) - 1; i >= 0 && head != ""; i-- {
		if entries[i].ID == head {
			branch = append(branch, entries[i])
			head = entries[i].ParentID
		}
	}
	if head != "" {
		return nil, fmt.Errorf("unknown session entry %q", head)
	}
	slices.Reverse(branch)
	return branch, nil
}

type contextItem struct {
	entryID string
	message agent.Message
	summary bool
}

func (h *history) context(head string) []contextItem {
	var items []contextItem
	branch := h.branch(head)
	for index := len(branch) - 1; index >= 0; index-- {
		if branch[index].Context == nil {
			continue
		}
		for _, item := range branch[index].Context.Messages {
			items = append(items, contextItem{entryID: item.EntryID, message: item.Message, summary: item.Summary})
		}
		branch = branch[index+1:]
		break
	}
	for _, entry := range branch {
		switch entry.Type {
		case EntryMessage:
			if message, included := ProjectMessage(*entry.Message); included {
				items = append(items, contextItem{entryID: entry.ID, message: message})
			}
		case EntryBranchSummary:
			items = append(items, contextItem{entryID: entry.ID, message: entry.BranchSummary.Message(), summary: true})
		case EntryCompaction:
			cut := len(items)
			if kept := entry.Compaction.FirstKeptID; kept != "" {
				cut = slices.IndexFunc(items, func(item contextItem) bool { return item.entryID == kept })
			}
			summary := textMessage("user", "Summary of earlier conversation:\n"+entry.Compaction.Summary)
			projected := make([]contextItem, 1, 1+len(items)-cut)
			projected[0] = contextItem{entryID: entry.ID, message: summary, summary: true}
			items = append(projected, items[cut:]...)
		}
	}
	return items
}

func (s *Session) continuable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.history.context(s.history.head())
	if len(items) == 0 {
		return false
	}
	last := items[len(items)-1]
	return !last.summary && last.message.Role != "assistant"
}

// HasPending reports whether Resume can continue the active context.
func (s *Session) HasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.history.context(s.history.head())
	if len(items) == 0 {
		return false
	}
	last := items[len(items)-1]
	if last.message.Role != "assistant" {
		return !last.summary
	}
	return slices.ContainsFunc(last.message.Content, func(block agent.Block) bool {
		return block.Type == "tool_call"
	})
}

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

func cloneEntry(entry Entry) Entry {
	entry.ToolState = slices.Clone(entry.ToolState)
	entry.ToolPreview = slices.Clone(entry.ToolPreview)
	entry.Context = entry.Context.Clone()
	if entry.Message != nil {
		message := cloneMessage(*entry.Message)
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

func (s *Session) append(ctx context.Context, entry Entry) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLocked(ctx, entry)
}

func (s *Session) appendLocked(ctx context.Context, entry Entry) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if entry.ID == "" {
		entry.ID = rand.Text()
	}
	entry.Time = time.Now().UTC()
	previous := s.history.head()
	selectsBranch := entry.Type == EntryBranch || entry.Type == EntryBranchSummary
	if !selectsBranch {
		entry.ParentID = previous
		if entry.Message != nil && entry.Model == "" {
			entry.Model = s.model
		}
	}
	err := s.history.validate(entry)
	if err != nil {
		return "", err
	}
	if s.store != nil {
		if err := s.store.Append(ctx, previous, cloneEntry(entry)); err != nil {
			return "", fmt.Errorf("append session entry: %w", err)
		}
	}
	s.history.record(entry)
	if selectsBranch {
		s.model = s.branchModel()
	}
	return entry.ID, nil
}

// Messages returns the model context for the active branch.
func (s *Session) Messages() []agent.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.history.context(s.history.head())
	messages := make([]agent.Message, len(items))
	for i, item := range items {
		messages[i] = cloneMessage(item.message)
	}
	return messages
}

// Entries returns all entries in append order, including other branches.
func (s *Session) Entries() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]Entry, len(s.history.entries))
	for i, entry := range s.history.entries {
		entries[i] = cloneEntry(entry)
	}
	return entries
}

// Head returns the current branch tip. The empty string denotes the root.
func (s *Session) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history.head()
}

// Fork selects an entry as the base of a new branch in the same transcript.
func (s *Session) Fork(ctx context.Context, entryID string) (err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	event := agent.Event{Type: agent.EventBranchChanged}
	defer func() { s.finish(op, event, err) }()
	event.EntryID, err = s.append(op.ctx, Entry{Type: EntryBranch, ParentID: entryID})
	return err
}
