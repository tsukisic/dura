package durablesession

import (
	"context"
	"errors"
	"fmt"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/transcript"
)

// WaitForBackgroundIdle lets a detached session continue recovery until its
// background work settles or parks without a timer.
func (s *Session) WaitForBackgroundIdle(ctx context.Context) error {
	bg := s.ensureBackgroundScheduler()
	if bg == nil {
		return durable.ErrClosed
	}
	for {
		changed, err := s.rt.BackgroundProgress(ctx)
		if err != nil || changed == nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-bg.done:
			if bg.err != nil {
				return bg.err
			}
			return errors.New("background scheduler exited unexpectedly")
		case <-changed:
		}
	}
}

func (s *Session) startBackgroundScheduler(ctx context.Context) error {
	var start bool
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		start, err = tx.HasBackgroundWork(generationKind)
		return err
	}); err != nil {
		return err
	}
	if start || s.autoCompaction.BackgroundThresholdTokens > 0 {
		s.ensureBackgroundScheduler()
	}
	return nil
}

type backgroundRunner struct {
	done chan struct{}
	err  error
}

// ensureBackgroundScheduler shares one runner and its exit status across conversations.
func (s *Session) ensureBackgroundScheduler() *backgroundRunner {
	s = s.Root()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.bg != nil {
		return s.bg
	}
	runner := s.runBackground
	if runner == nil {
		runner = s.rt.RunBackground
	}
	bg := &backgroundRunner{done: make(chan struct{})}
	s.bg = bg
	go func() {
		bg.err = runner(s.lifeCtx)
		close(bg.done)
	}()
	return bg
}

func (s *Session) startBackgroundCompaction(ctx context.Context, task *durable.TaskContext, request requestState) error {
	ctx = transcript.WithCompactionReason(ctx, "threshold")
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		input := newCompactionInput(ctx, request, state.head(), s.autoCompaction.Retain())
		submission := input.submission(request.ID + ":background-compaction")
		submission.Background = true
		submission.ConversationID = s.conversationID()
		if _, err := tx.Submit(submission); err != nil {
			return err
		}
		request.PreflightDone = true
		return tx.Checkpoint(phaseModel, request)
	})
	if err == nil {
		s.ensureBackgroundScheduler()
	}
	return err
}

type compactionWrite struct {
	TaskID durable.TaskID   `json:"taskId"`
	Tail   string           `json:"tail"`
	Reason string           `json:"reason"`
	Entry  transcript.Entry `json:"entry"`
}

type compactionPlacement struct {
	write    compactionWrite
	messages []agent.Message
}

func (p compactionPlacement) event() agent.Event {
	entry := p.write.Entry
	event := agent.Event{Type: agent.EventCompactionEnd, Reason: p.write.Reason, Background: true, Usage: entry.Usage}
	if p.messages == nil {
		event.Error = "compaction selection is stale"
		return event
	}
	event.EntryID, event.StopReason, event.Message = entry.ID, entry.StopReason, &p.messages[0]
	event.EstimatedTokensAfter = agent.EstimateInputTokens(agent.Request{Messages: p.messages})
	return event
}

func (s *Session) settleBackgroundCompaction(
	ctx context.Context, task *durable.TaskContext, input compactionInput, entry *transcript.Entry, reason error, usage agent.Usage,
) error {
	s.transcriptMu.Lock()
	var placements []compactionPlacement
	s.mu.Lock()
	idle := s.active == nil && !s.closed
	s.mu.Unlock()
	id := task.Task().ID
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if err := s.recordCompactionUsage(tx, input.Model, usage); err != nil {
			return err
		}
		if entry == nil {
			return completeCompaction(tx, compactionResult{}, reason)
		}
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		state.CompactionWrites = append(state.CompactionWrites, compactionWrite{
			TaskID: id, Tail: input.Tail, Reason: input.Reason, Entry: *entry,
		})
		if state.Active == 0 && (s.isChild() || idle) {
			placements, err = placeCompactionWrites(ctx, tx, s.conversationID(), &state)
		} else {
			err = s.putStateTx(tx, state)
		}
		if err != nil {
			return err
		}
		if s.isChild() {
			tx.AfterCommit(func() {
				if target := s.loadedConversation(s.conversationID()); target != nil {
					target.cacheCompactionPlacements(placements)
				}
			})
		}
		return tx.Complete(compactionResult{SubmissionID: id})
	})
	if err == nil && !s.isChild() {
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

// Place against committed entries, including earlier writes in this transaction.
func placeCompactionWrites(ctx context.Context, tx *durable.Tx, convID string, state *persistedState) ([]compactionPlacement, error) {
	if len(state.CompactionWrites) == 0 {
		return nil, nil
	}
	records, err := tx.Entries(convID)
	if err != nil {
		return nil, err
	}
	entries, err := decodeEntries(records)
	if err != nil {
		return nil, err
	}
	tree, err := transcript.NewTree(ctx, entries)
	if err != nil {
		return nil, err
	}
	if tree.Head() != state.head() {
		return nil, transcript.ErrStoreConflict
	}
	var placements []compactionPlacement
	for _, write := range state.CompactionWrites {
		placement := compactionPlacement{write: write}
		if tree.CanPlaceCompaction(write.Tail, write.Entry.Compaction.FirstKeptID) {
			entry := &placement.write.Entry
			entry.ParentID = state.head()
			if err := tree.ValidateAppend(*entry); err != nil {
				return nil, err
			}
			if err := appendEntryConv(tx, convID, state, entry); err != nil {
				return nil, err
			}
			tree.AppendValidated(*entry)
			placement.messages = tree.Messages()
		}
		placements = append(placements, placement)
	}
	state.CompactionWrites = nil
	if err := putStateConv(tx, convID, *state); err != nil {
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
		state, err := s.readStateTx(tx)
		if err != nil || state.Active != 0 {
			return err
		}
		placements, err = placeCompactionWrites(ctx, tx, s.conversationID(), &state)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("place queued compaction: %w", err)
	}
	s.cacheCompactionPlacements(placements)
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
