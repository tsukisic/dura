package durablesession

import (
	"context"
	"fmt"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// QueueOnAbortKeep marks a queued inbox message to survive explicit Abort().
const QueueOnAbortKeep = "keep"

// QueuedMessage is a persisted Steer or FollowUp entry in the durable inbox.
// It embeds agent.Message to keep the persisted JSON flat.
type QueuedMessage struct {
	agent.Message
	OnAbort string `json:"onAbort,omitempty"`
}

func (state *persistedState) pruneAbortedQueues() {
	state.Steer = pruneAbortedQueue(state.Steer)
	state.FollowUp = pruneAbortedQueue(state.FollowUp)
}

func pruneAbortedQueue(queue []QueuedMessage) []QueuedMessage {
	var kept []QueuedMessage
	for _, item := range queue {
		if item.OnAbort == QueueOnAbortKeep {
			kept = append(kept, item)
		}
	}
	return kept
}

func queuedToMessages(queue []QueuedMessage) []agent.Message {
	if len(queue) == 0 {
		return nil
	}
	msgs := make([]agent.Message, len(queue))
	for i, item := range queue {
		msgs[i] = item.Message
	}
	return msgs
}

func takeQueuedMessages(queue *[]QueuedMessage, mode sdk.QueueMode) []agent.Message {
	msgs := queuedToMessages(*queue)
	taken := sdk.TakeQueued(&msgs, mode)
	if mode == sdk.QueueAll {
		*queue = nil
	} else {
		(*queue)[0] = QueuedMessage{}
		if *queue = (*queue)[1:]; len(*queue) == 0 {
			*queue = nil
		}
	}
	return taken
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

type inboxBoundary uint8

const (
	boundaryBackgroundWrite inboxBoundary = iota
	boundaryIdleFlush
	boundaryRestore
	boundaryChildSettle
	boundaryTurnAdvance
	boundaryAdmitInput
	boundaryAdmitQueued
	boundaryAdmitRetry
)

type inboxOptions struct {
	Boundary                   inboxBoundary
	SteeringMode, FollowUpMode sdk.QueueMode
	ContinueTools              bool
	MaxTurns                   int
}

type inboxResult struct {
	Placements           []compactionPlacement
	Placed, Stale        int
	Selected             []agent.Message
	Entries              []transcript.Entry
	EntryIDs             []string
	HasWork, MaxTurnsHit bool
}

// placeInbox applies the unified per-conversation compaction write placement
// and queued input selection rules inside an open durable transaction.
func placeInbox(ctx context.Context, tx *durable.Tx, convID string, state *persistedState, opts inboxOptions) (inboxResult, error) {
	var res inboxResult
	if (opts.Boundary == boundaryRestore || opts.Boundary == boundaryIdleFlush) && state.Active != 0 {
		return res, nil
	}
	if opts.Boundary == boundaryAdmitQueued && len(state.Steer) == 0 && len(state.FollowUp) == 0 {
		return res, nil
	}
	if len(state.CompactionWrites) > 0 {
		records, err := tx.Entries(convID)
		if err != nil {
			return res, err
		}
		entries, err := decodeEntries(records)
		if err != nil {
			return res, err
		}
		tree, err := transcript.NewTree(ctx, entries)
		if err != nil {
			return res, err
		}
		if tree.Head() != state.head() {
			return res, transcript.ErrStoreConflict
		}
		for _, write := range state.CompactionWrites {
			placement := compactionPlacement{write: write}
			if tree.CanPlaceCompaction(write.Tail, write.Entry.Compaction.FirstKeptID) {
				entry := &placement.write.Entry
				entry.ParentID = state.head()
				if err := tree.ValidateAppend(*entry); err != nil {
					return res, err
				}
				if err := appendEntryConv(tx, convID, state, entry); err != nil {
					return res, err
				}
				tree.AppendValidated(*entry)
				placement.messages = tree.Messages()
				res.Placed++
				res.EntryIDs = append(res.EntryIDs, entry.ID)
			} else {
				res.Stale++
			}
			res.Placements = append(res.Placements, placement)
		}
		state.CompactionWrites = nil
		if err := putStateConv(tx, convID, *state); err != nil {
			return res, err
		}
	}
	switch opts.Boundary {
	case boundaryTurnAdvance:
		res.HasWork = len(state.Steer) > 0 || opts.ContinueTools || len(state.FollowUp) > 0
		if !res.HasWork {
			return res, nil
		}
		if opts.MaxTurns > 0 && state.TurnCount >= opts.MaxTurns {
			res.MaxTurnsHit = true
			return res, nil
		}
	case boundaryAdmitQueued:
		res.HasWork = true
	default:
		return res, nil
	}
	if len(state.Steer) > 0 {
		res.Selected = takeQueuedMessages(&state.Steer, opts.SteeringMode)
	} else if opts.Boundary == boundaryAdmitQueued || !opts.ContinueTools {
		res.Selected = takeQueuedMessages(&state.FollowUp, opts.FollowUpMode)
	}
	if opts.Boundary == boundaryTurnAdvance {
		for _, input := range res.Selected {
			entry := transcript.MessageEntry(input)
			if err := appendEntryConv(tx, convID, state, &entry); err != nil {
				return res, err
			}
			res.Entries = append(res.Entries, entry)
			res.EntryIDs = append(res.EntryIDs, entry.ID)
		}
	}
	return res, nil
}

func (s *Session) cacheCompactionPlacements(placements []compactionPlacement) {
	if len(placements) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range placements {
		if p.messages != nil {
			s.entries = append(s.entries, p.write.Entry)
			s.messages = p.messages
		}
	}
}

func (s *Session) emitCompactionPlacements(placements []compactionPlacement) {
	for _, p := range placements {
		s.emit(p.event())
	}
}

func (s *Session) cacheAdmittedTx(tx *durable.Tx, state persistedState, placements []compactionPlacement, entries []transcript.Entry) {
	traceID, sessionID := state.TraceID, state.SessionID
	tx.AfterCommit(func() {
		s.mu.Lock()
		if traceID != "" {
			s.traceID = traceID
		}
		if sessionID != "" {
			s.sessionID = sessionID
		}
		s.mu.Unlock()
		s.cacheCompactionPlacements(placements)
		s.cacheCommittedMessages(entries, false)
	})
}

func (s *Session) admitRootTurnTx(
	ctx context.Context, tx *durable.Tx, state *persistedState, boundary inboxBoundary, in admission,
) (durable.TurnSubmission, []compactionPlacement, error) {
	res, err := placeInbox(ctx, tx, s.conversationID(), state, inboxOptions{Boundary: boundary})
	if err != nil {
		return durable.TurnSubmission{}, nil, err
	}
	sub, err := s.admitSubmission(tx, state, in)
	if err != nil {
		return durable.TurnSubmission{}, nil, err
	}
	s.cacheAdmittedTx(tx, *state, res.Placements, in.entries)
	return sub, res.Placements, nil
}

func (s *Session) flushIdleCompactionWrites(ctx context.Context) ([]compactionPlacement, error) {
	var res inboxResult
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		res, err = placeInbox(ctx, tx, s.conversationID(), &state, inboxOptions{Boundary: boundaryIdleFlush})
		if err == nil && len(res.Placements) > 0 {
			placements := res.Placements
			tx.AfterCommit(func() { s.cacheCompactionPlacements(placements) })
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("place queued compaction: %w", err)
	}
	return res.Placements, nil
}
