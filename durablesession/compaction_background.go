package durablesession

import (
	"context"
	"fmt"
	"slices"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/transcript"
)

func (s *Session) startBackgroundScheduler(ctx context.Context) error {
	// Restart existing background work (compaction, subagent drivers, etc.)
	// even when automatic compaction is disabled.
	graph, err := s.rt.TaskGraph(ctx)
	if err != nil {
		return err
	}
	start := s.autoCompaction.BackgroundThresholdTokens > 0
	for _, node := range graph.Tasks {
		if node.Kind == generationKind && node.Blocked != "" {
			return fmt.Errorf("durablesession: cannot recover generation %d v%d: %s", node.ID, node.Version, node.Blocked)
		}
		start = start || node.Background
	}
	if start {
		s.ensureBackgroundScheduler()
	}
	return nil
}

type backgroundRunner struct {
	done chan struct{}
	err  error
}

// ensureBackgroundScheduler idempotently starts the single background scheduler
// for this Session. Runtime.Close stops it and drains active background workers.
// Multiple waiters (foreground wait loops and Close) can observe done/err safely.
func (s *Session) ensureBackgroundScheduler() *backgroundRunner {
	s.mu.Lock()
	if s.closed {
		bg := s.bg
		s.mu.Unlock()
		return bg
	}
	if s.bg != nil {
		select {
		case <-s.bg.done:
			// If the previous background loop exited with an error, expose it to
			// waiters rather than spinning in a tight restart loop; if it exited
			// cleanly while the session is still open, allow a fresh restart.
			if s.bg.err != nil {
				bg := s.bg
				s.mu.Unlock()
				return bg
			}
		default:
			bg := s.bg
			s.mu.Unlock()
			return bg
		}
	}
	runner := s.runBackground
	if runner == nil {
		runner = s.rt.RunBackground
	}
	bg := &backgroundRunner{done: make(chan struct{})}
	s.bg = bg
	s.mu.Unlock()
	go func() {
		bg.err = runner(context.Background())
		close(bg.done)
	}()
	return bg
}

func (s *Session) startBackgroundCompaction(ctx context.Context, task *durable.TaskContext, request requestState) error {
	ctx = transcript.WithCompactionReason(ctx, "threshold")
	err := task.Commit(ctx, func(tx *durable.Tx) error {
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
func (s *Session) placeCompactionWrites(ctx context.Context, tx *durable.Tx, state *persistedState, prior *transcript.Entry) ([]compactionPlacement, error) {
	if len(state.CompactionWrites) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	entries := slices.Clone(s.entries)
	s.mu.Unlock()
	if prior != nil {
		entries = append(entries, *prior)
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
			if err := appendEntry(tx, state, entry); err != nil {
				return nil, err
			}
			tree.AppendValidated(*entry)
			placement.messages = tree.Messages()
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
