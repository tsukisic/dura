package transcript

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
)

// Tree indexes append-ordered entries for validation and context projection.
// Callers own synchronization and keep input entries immutable.
type Tree struct {
	entries []Entry
	byID    map[string]int
}

// NewTree validates an append-ordered transcript. It borrows entry payloads.
func NewTree(ctx context.Context, entries []Entry) (*Tree, error) {
	h := &Tree{byID: make(map[string]int, len(entries))}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := h.ValidateAppend(entry); err != nil {
			return nil, fmt.Errorf("load session entry %q: %w", entry.ID, err)
		}
		h.AppendValidated(entry)
	}
	return h, nil
}

// ValidateEntries checks an append-ordered transcript without opening a model session.
func ValidateEntries(ctx context.Context, entries []Entry) error {
	_, err := NewTree(ctx, entries)
	return err
}

// Head returns the latest entry ID or the root of an empty transcript.
func (h *Tree) Head() string {
	if len(h.entries) == 0 {
		return ""
	}
	return h.entries[len(h.entries)-1].ID
}

// ValidateAppend checks an entry against the current tree before a commit.
func (h *Tree) ValidateAppend(entry Entry) error {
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
			if slices.IndexFunc(items, func(item ContextMessage) bool { return item.EntryID == kept }) < 0 {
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

// AppendValidated adds an entry previously checked by ValidateAppend against
// the same tree state. Engines call it after a successful store commit.
func (h *Tree) AppendValidated(entry Entry) {
	if h.byID == nil {
		h.byID = make(map[string]int)
	}
	h.byID[entry.ID] = len(h.entries)
	h.entries = append(h.entries, entry)
}

func (h *Tree) branch(head string) []Entry {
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

func (h *Tree) context(head string) []ContextMessage {
	var items []ContextMessage
	branch := h.branch(head)
	for index := len(branch) - 1; index >= 0; index-- {
		if branch[index].Context == nil {
			continue
		}
		items = append(items, branch[index].Context.Messages...)
		branch = branch[index+1:]
		break
	}
	for _, entry := range branch {
		switch entry.Type {
		case EntryMessage:
			if message, included := ProjectMessage(*entry.Message); included {
				items = append(items, ContextMessage{EntryID: entry.ID, Message: message})
			}
		case EntryBranchSummary:
			items = append(items, ContextMessage{EntryID: entry.ID, Message: entry.BranchSummary.Message(), Summary: true})
		case EntryCompaction:
			cut := len(items)
			if kept := entry.Compaction.FirstKeptID; kept != "" {
				cut = slices.IndexFunc(items, func(item ContextMessage) bool { return item.EntryID == kept })
			}
			summary := entry.Compaction.Message()
			projected := make([]ContextMessage, 1, 1+len(items)-cut)
			projected[0] = ContextMessage{EntryID: entry.ID, Message: summary, Summary: true}
			items = append(projected, items[cut:]...)
		}
	}
	return items
}

// Entries returns an independent copy of all entries, including inactive branches.
func (h *Tree) Entries() []Entry { return CloneEntries(h.entries) }

// Model returns the last selected model on the active branch.
func (h *Tree) Model() string { return BranchModel(h.entries, h.Head()) }

// Context projects the active branch in model order. Callers treat the
// returned message payloads as read-only or clone them before editing.
func (h *Tree) Context() []ContextMessage { return h.context(h.Head()) }

// Messages returns independent messages for the active model context.
func (h *Tree) Messages() []agent.Message {
	items := h.Context()
	messages := make([]agent.Message, len(items))
	for i, item := range items {
		messages[i] = CloneMessage(item.Message)
	}
	return messages
}

// CanPlaceCompaction checks that tail is still on the active branch and that
// firstKept remains visible in its model context.
func (h *Tree) CanPlaceCompaction(tail, firstKept string) bool {
	for id := h.Head(); id != ""; id = h.entries[h.byID[id]].ParentID {
		if id == tail {
			return slices.ContainsFunc(h.Context(), func(item ContextMessage) bool {
				return item.EntryID == firstKept
			})
		}
	}
	return false
}
