package session

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
)

// Store loads entries in append order and atomically appends an entry when
// previousID matches the most recent entry's ID. An empty previousID selects an
// empty store. A conflicting append returns ErrStoreConflict.
type Store interface {
	Load(context.Context) ([]Entry, error)
	Append(ctx context.Context, previousID string, entry Entry) error
}

func (s *Session) continuable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.history.Context()
	if len(items) == 0 {
		return false
	}
	last := items[len(items)-1]
	return !last.Summary && last.Message.Role != "assistant"
}

// HasPending reports whether Resume can continue the active context.
func (s *Session) HasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.history.Context()
	if len(items) == 0 {
		return false
	}
	last := items[len(items)-1]
	if last.Message.Role != "assistant" {
		return !last.Summary
	}
	return slices.ContainsFunc(last.Message.Content, func(block agent.Block) bool {
		return block.Type == "tool_call"
	})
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
	previous := s.history.Head()
	selectsBranch := entry.Type == EntryBranch || entry.Type == EntryBranchSummary
	if !selectsBranch {
		entry.ParentID = previous
		if entry.Message != nil && entry.Model == "" {
			entry.Model = s.model
		}
	}
	err := s.history.ValidateAppend(entry)
	if err != nil {
		return "", err
	}
	if s.store != nil {
		if err := s.store.Append(ctx, previous, transcript.CloneEntry(entry)); err != nil {
			return "", fmt.Errorf("append session entry: %w", err)
		}
	}
	s.history.AppendValidated(entry)
	if selectsBranch {
		s.model = s.branchModel()
	}
	return entry.ID, nil
}

// Messages returns the model context for the active branch.
func (s *Session) Messages() []agent.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history.Messages()
}

// Entries returns all entries in append order, including other branches.
func (s *Session) Entries() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history.Entries()
}

// Head returns the current branch tip. The empty string denotes the root.
func (s *Session) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.history.Head()
}

// Fork selects an entry as the base of a new branch in the same transcript.
func (s *Session) Fork(ctx context.Context, entryID string) (err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	event := agent.Event{Type: agent.EventBranchChanged}
	defer func() { s.finish(op, event, err) }()
	event.EntryID, err = s.append(op.ctx, transcript.ForkEntry(entryID))
	return err
}
