package durablesession

import (
	"context"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
)

func (s *Session) startBackgroundScheduler(ctx context.Context) error {
	// Restart existing background work even when new admissions are disabled.
	if s.autoCompaction.BackgroundThresholdTokens == 0 {
		graph, err := s.rt.TaskGraph(ctx)
		if err != nil {
			return err
		}
		found := false
		for _, node := range graph.Tasks {
			found = found || node.Background && node.Kind == compactionKind
		}
		if !found {
			return nil
		}
	}
	// Runtime.Close stops the background scheduler and its provider calls.
	s.backgroundDone = make(chan error, 1)
	go func() { s.backgroundDone <- s.rt.RunBackground(context.Background()) }()
	return nil
}

func (s *Session) startBackgroundCompaction(ctx context.Context, task *durable.TaskContext, request requestState) error {
	ctx = session.WithCompactionReason(ctx, "threshold")
	return task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		input := newCompactionInput(ctx, request, state.head(), s.autoCompaction.Retain())
		submission := input.submission(request.ID + ":background-compaction")
		submission.Background = true
		if _, err := tx.Submit(submission); err != nil {
			return err
		}
		request.PreflightDone = true
		return tx.Checkpoint(phaseModel, request)
	})
}

type compactionWrite struct {
	TaskID durable.TaskID `json:"taskId"`
	Tail   string         `json:"tail"`
	Reason string         `json:"reason"`
	Entry  session.Entry  `json:"entry"`
}

type compactionPlacement struct {
	write    compactionWrite
	messages []agent.Message
}

func (p compactionPlacement) event() agent.Event {
	entry := p.write.Entry
	event := agent.Event{Type: agent.EventCompactionEnd, Reason: p.write.Reason, Usage: entry.Usage}
	if p.messages == nil {
		event.Error = "compaction selection is stale"
		return event
	}
	event.EntryID, event.StopReason, event.Message = entry.ID, entry.StopReason, &p.messages[0]
	return event
}

func (s *Session) settleBackgroundCompaction(
	ctx context.Context, task *durable.TaskContext, input compactionInput, entry *session.Entry, reason error, usage agent.Usage,
) error {
	s.transcriptMu.Lock()
	var placements []compactionPlacement
	s.mu.Lock()
	idle := s.active == nil && !s.closed
	s.mu.Unlock()
	id := task.Task().ID
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if err := recordCompactionUsage(tx, input.Model, usage); err != nil {
			return err
		}
		if entry == nil {
			return completeCompaction(tx, compactionResult{}, reason)
		}
		state, err := readState(tx)
		if err != nil {
			return err
		}
		state.CompactionWrites = append(state.CompactionWrites, compactionWrite{
			TaskID: id, Tail: input.Tail, Reason: input.Reason, Entry: *entry,
		})
		if idle && state.Active == 0 {
			placements, err = s.placeCompactionWrites(ctx, tx, &state, nil)
		} else {
			err = tx.PutDocument(stateDocument, state)
		}
		if err != nil {
			return err
		}
		return tx.Complete(compactionResult{SubmissionID: id})
	})
	if err == nil {
		s.cacheCompactionPlacements(placements)
	}
	s.transcriptMu.Unlock()
	if err == nil {
		for _, placement := range placements {
			s.emit(placement.event())
		}
	}
	return err
}

// Called with exclusive transcript access, either from a generation boundary
// or while transcriptMu prevents a new operation from starting.
func (s *Session) placeCompactionWrites(ctx context.Context, tx *durable.Tx, state *persistedState, prior *session.Entry) ([]compactionPlacement, error) {
	if len(state.CompactionWrites) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	entries, provider, model := slices.Clone(s.entries), s.provider, s.model
	s.mu.Unlock()
	if prior != nil {
		entries = append(entries, *prior)
	}
	var placements []compactionPlacement
	for _, write := range state.CompactionWrites {
		projection, err := session.OpenStore(ctx, historyStore{entries: entries}, session.Config{Provider: provider, Model: model})
		if err != nil {
			return nil, err
		}
		if projection.Head() != state.head() {
			return nil, session.ErrStoreConflict
		}
		placement := compactionPlacement{write: write}
		if projection.CanPlaceCompaction(write.Tail, write.Entry.Compaction.FirstKeptID) {
			entry := &placement.write.Entry
			entry.ParentID = state.head()
			if err := appendEntry(tx, state, entry); err != nil {
				return nil, err
			}
			entries = append(entries, *entry)
			history, err := session.OpenStore(ctx, historyStore{entries: entries}, session.Config{Provider: provider, Model: model})
			if err != nil {
				return nil, err
			}
			placement.messages = history.Messages()
		}
		placements = append(placements, placement)
	}
	state.CompactionWrites = nil
	if err := tx.PutDocument(stateDocument, *state); err != nil {
		return nil, err
	}
	return placements, nil
}

func (s *Session) cacheCompactionPlacements(placements []compactionPlacement) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, placement := range placements {
		if placement.messages != nil {
			s.entries = append(s.entries, placement.write.Entry)
			s.messages = placement.messages
		}
	}
}

func (s *Session) publishCompactionPlacements(placements []compactionPlacement) {
	s.cacheCompactionPlacements(placements)
	for _, placement := range placements {
		s.emit(placement.event())
	}
}

func (s *Session) flushIdleCompactionWrites(ctx context.Context) ([]compactionPlacement, error) {
	var placements []compactionPlacement
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active != 0 {
			return err
		}
		placements, err = s.placeCompactionWrites(ctx, tx, &state, nil)
		return err
	})
	if err == nil {
		s.cacheCompactionPlacements(placements)
	} else {
		return nil, fmt.Errorf("place queued compaction: %w", err)
	}
	return placements, nil
}

func (s *Session) acquireBackgroundProvider() (agent.Provider, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	provider := s.provider
	done := make(chan struct{})
	if s.backgroundProviders == nil {
		s.backgroundProviders = make(map[chan struct{}]struct{})
	}
	s.backgroundProviders[done] = struct{}{}
	return provider, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.backgroundProviders, done)
		close(done)
	}
}
