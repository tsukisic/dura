package durablesession

import (
	"context"
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
)

// Entries returns all transcript entries in append order, including other branches.
func (s *Session) Entries() []session.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := slices.Clone(s.entries)
	for i := range entries {
		entry := &entries[i]
		entry.ToolState = slices.Clone(entry.ToolState)
		entry.ToolPreview = slices.Clone(entry.ToolPreview)
		entry.Context = entry.Context.Clone()
		if entry.Message != nil {
			message := cloneMessage(*entry.Message)
			entry.Message = &message
		}
		if entry.Usage != nil {
			usage := *entry.Usage
			entry.Usage = &usage
		}
		entry.ModelUsage = agent.CloneModelUsage(entry.ModelUsage)
		if entry.Compaction != nil {
			compaction := *entry.Compaction
			entry.Compaction = &compaction
		}
		if entry.BranchSummary != nil {
			summary := *entry.BranchSummary
			entry.BranchSummary = &summary
		}
	}
	return entries
}

// Head returns the active branch tip. The empty string denotes the root.
func (s *Session) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head()
}

func (s *Session) head() string {
	if len(s.entries) == 0 {
		return ""
	}
	return s.entries[len(s.entries)-1].ID
}

func (s *Session) branchModel() string {
	if model := session.BranchModel(s.entries, s.head()); model != "" {
		return model
	}
	return s.baseModel
}

// Fork creates a new active branch at entryID. An empty ID selects the root.
func (s *Session) Fork(ctx context.Context, entryID string) error {
	return s.editHistory(ctx, agent.EventBranchChanged, func(ctx context.Context, history *session.Session) error {
		return history.Fork(ctx, entryID)
	})
}

// Compact summarizes older context with the current model and retains at least
// keepLast recent messages, preserving complete tool-call groups.
func (s *Session) Compact(ctx context.Context, keepLast int) error {
	return s.startManualCompaction(ctx, keepLast)
}

// Reuse the JSONL session's tree validation, projection, and compaction
// through its Store contract. Generation and effect admission use durable phases.
func (s *Session) openHistory(ctx context.Context) (*session.Session, error) {
	s.mu.Lock()
	provider, model := s.provider, s.model
	s.mu.Unlock()
	return s.historyProjection(ctx, provider, model)
}

func (s *Session) historyProjection(ctx context.Context, provider agent.Provider, model string) (*session.Session, error) {
	s.mu.Lock()
	entries := slices.Clone(s.entries)
	s.mu.Unlock()
	return session.OpenStore(ctx, historyStore{rt: s.rt, entries: entries}, session.Config{
		Provider: provider, Model: model, Controls: s.controls,
	})
}

func (s *Session) editHistory(
	ctx context.Context, endType agent.EventType, edit func(context.Context, *session.Session) error,
) (err error) {
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	end := agent.Event{Type: endType}
	defer func() { err = s.endOperation(op, end, err) }()

	provider, model := s.acquireProvider()
	defer s.releaseProvider()
	history, err := s.historyProjection(op.ctx, provider, model)
	if err != nil {
		return err
	}
	detach := history.Subscribe(func(event agent.Event) {
		if event.Type == endType {
			end = event
		} else {
			s.emit(event)
		}
	})
	defer detach()
	if err := edit(op.ctx, history); err != nil {
		return err
	}
	entries, messages := history.Entries(), history.Messages()
	s.mu.Lock()
	oldHead := s.head()
	s.entries, s.messages = entries, messages
	if s.head() != oldHead {
		s.model = s.branchModel()
	}
	s.mu.Unlock()
	return nil
}

type historyStore struct {
	rt      *durable.Runtime
	entries []session.Entry
	commit  func(context.Context, string, session.Entry) error
}

func (store historyStore) Load(ctx context.Context) ([]session.Entry, error) {
	return store.entries, ctx.Err()
}

func (store historyStore) Append(ctx context.Context, previousID string, entry session.Entry) error {
	if store.commit != nil {
		return store.commit(ctx, previousID, entry)
	}
	return store.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return session.ErrBusy
		}
		if state.head() != previousID {
			return session.ErrStoreConflict
		}
		state.NextModel = ""
		return appendEntry(tx, &state, &entry)
	})
}

// A fork can end inside a tool batch. Close the inherited exchange with
// unknown outcomes before appending the new prompt.
func incompleteToolResults(messages []agent.Message) []session.Entry {
	resolved := make(map[string]bool)
	last := len(messages) - 1
	for last >= 0 && messages[last].Role == "tool" {
		resolved[messages[last].ToolCallID] = true
		last--
	}
	if last < 0 || messages[last].Role != "assistant" {
		return nil
	}
	var entries []session.Entry
	for _, block := range messages[last].Content {
		if block.Type == "tool_call" && !resolved[block.ID] {
			message := toolError(block.ID, "no tool result was recorded on this branch. Verify its outcome before repeating it")
			entries = append(entries, messageEntry(message))
		}
	}
	return entries
}
