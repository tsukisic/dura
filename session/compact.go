package session

import (
	"context"
	"errors"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
)

// Compact summarizes the older model context while retaining at least keepLast
// recent messages and complete tool-call groups. The original entries remain
// in the branch tree. A failed summary leaves the active context unchanged.
func (s *Session) Compact(ctx context.Context, keepLast int) error {
	return s.CompactWithCheckpoint(ctx, keepLast, nil)
}

// CompactWithCheckpoint lets durable storage journal the selected boundary
// before the model request. A checkpoint error stops the attempt before streaming.
func (s *Session) CompactWithCheckpoint(ctx context.Context, keepLast int, checkpoint func(context.Context, string) error) (err error) {
	if keepLast < 0 {
		return errors.New("keepLast must be non-negative")
	}
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	reason, _ := transcript.CompactionOptions(ctx)
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: reason}
	defer func() {
		end.Aborted = compactionAborted(err)
		s.finish(op, end, err)
	}()
	provider, model := s.acquireProvider()
	defer s.releaseRequest()
	return s.compact(op.ctx, keepLast, model, provider, &end, end.Reason == "overflow", checkpoint)
}

func (s *Session) compactInTurn(ctx context.Context, keepLast int, model string, provider agent.Provider, willRetry bool) (err error) {
	reason, _ := transcript.CompactionOptions(ctx)
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: reason}
	defer func() {
		if errors.Is(err, transcript.ErrNothingToCompact) {
			return
		}
		if err != nil {
			end.Error = err.Error()
			end.Aborted = compactionAborted(err)
		}
		s.emit(end)
	}()
	return s.compact(ctx, keepLast, model, provider, &end, willRetry, nil)
}

func compactionAborted(err error) bool {
	return errors.Is(err, context.Canceled)
}

func (s *Session) compact(ctx context.Context, keepLast int, model string, provider agent.Provider, end *agent.Event, willRetry bool, checkpoint func(context.Context, string) error) error {
	s.mu.Lock()
	items := s.history.Context()
	s.mu.Unlock()
	plan, err := transcript.PlanCompaction(items, keepLast)
	if err != nil {
		return err
	}
	s.emit(agent.Event{Type: agent.EventCompactionStart, Reason: end.Reason})
	stream := controlledProvider{next: provider, controls: s.controls, event: s.emit, reason: end.Reason}
	entry, err := transcript.BuildCompaction(ctx, plan, model, stream.Stream, checkpoint)
	if err != nil {
		return err
	}
	entry.ID, err = s.append(ctx, entry)
	if err != nil {
		return err
	}
	end.EntryID, end.StopReason, end.Usage = entry.ID, entry.StopReason, entry.Usage
	end.WillRetry = willRetry
	end.FirstKeptEntryID = plan.FirstKeptID
	end.TokensBefore = plan.TokensBefore
	end.EstimatedTokensAfter = transcript.EstimateInputTokens(agent.Request{Messages: s.Messages()})
	message := entry.Compaction.Message()
	end.Message = &message
	return nil
}
