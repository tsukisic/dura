package durablesession

import (
	"context"
	"errors"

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

// HasBackgroundWork reports whether any background tasks remain live in SQLite.
func (s *Session) HasBackgroundWork(ctx context.Context) (bool, error) {
	var has bool
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		has, err = tx.HasBackgroundWork(generationKind)
		return err
	})
	return has, err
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

func (s *Session) settleBackgroundCompaction(
	ctx context.Context, task *durable.TaskContext, input compactionInput, entry *transcript.Entry, reason error, usage agent.Usage,
) error {
	s.transcriptMu.Lock()
	var res inboxResult
	s.mu.Lock()
	idle := s.active == nil && !s.closed
	s.mu.Unlock()
	id := task.Task().ID
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if entry == nil {
			if err := s.recordCompactionUsage(tx, input.Model, usage); err != nil {
				return err
			}
			return completeCompaction(tx, compactionResult{}, reason)
		}
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		subID, added, err := enqueueWrite(tx, s.conversationID(), &state, id, compactionWrite{
			Tail: input.Tail, Reason: input.Reason, Entry: *entry,
		})
		if err != nil {
			return err
		}
		if added {
			if err := s.recordCompactionUsage(tx, input.Model, usage); err != nil {
				return err
			}
			if state.Active == 0 && (s.isChild() || idle) {
				res, err = placeInbox(ctx, tx, s.conversationID(), &state, inboxOptions{Boundary: boundaryBackgroundWrite})
				if err != nil {
					return err
				}
			}
		}
		if len(res.Placements) > 0 {
			placements := res.Placements
			tx.AfterCommit(func() {
				if target := s.loadedConversation(s.conversationID()); target != nil {
					target.cacheCompactionPlacements(placements)
				}
			})
		}
		return tx.Complete(compactionResult{SubmissionID: subID})
	})
	s.transcriptMu.Unlock()
	if err == nil {
		s.emitCompactionPlacements(res.Placements)
	}
	return err
}

// Background work can outlive the projection that started it.
func (s *Session) emitCompactionEvent(event agent.Event) {
	if event.Background {
		if target := s.loadedConversation(s.conversationID()); target != nil {
			target.emit(event)
		}
		return
	}
	s.emit(event)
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
