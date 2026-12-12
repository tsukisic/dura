package durablesession

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"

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

// Internal inbox keys occupy a reserved namespace in both submissions and tasks.
const inboxKeyPrefix = "dura:inbox:"

type inboxMode string

const (
	inboxSteer    inboxMode = "steer"
	inboxFollowUp inboxMode = "followUp"
	inboxWrite    inboxMode = "write"
)

type inboxItem struct {
	SubmissionID int64            `json:"submissionId"`
	Mode         inboxMode        `json:"mode"`
	Input        *QueuedMessage   `json:"input,omitempty"`
	Write        *compactionWrite `json:"write,omitempty"`
}

func validateInboxItems(convID string, items []inboxItem) error {
	for i, item := range items {
		if item.SubmissionID <= 0 {
			return fmt.Errorf("durable session: invalid inbox item %d in %q: non-positive submission id %d", i, convID, item.SubmissionID)
		}
		switch item.Mode {
		case inboxSteer, inboxFollowUp:
			if item.Input == nil || item.Write != nil {
				return fmt.Errorf("durable session: invalid %q inbox item %d (submission %d) in %q: expected input payload only", item.Mode, i, item.SubmissionID, convID)
			}
		case inboxWrite:
			if item.Write == nil || item.Input != nil || item.Write.Entry.Compaction == nil {
				return fmt.Errorf("durable session: invalid write inbox item %d (submission %d) in %q: expected compaction write payload", i, item.SubmissionID, convID)
			}
		default:
			return fmt.Errorf("durable session: unknown inbox mode %q at item %d (submission %d) in %q", item.Mode, i, item.SubmissionID, convID)
		}
	}
	return nil
}

func (state *persistedState) hasInboxMode(mode inboxMode) bool {
	return slices.ContainsFunc(state.Inbox, func(item inboxItem) bool { return item.Mode == mode })
}

func (state *persistedState) hasQueuedInput() bool {
	return state.hasInboxMode(inboxSteer) || state.hasInboxMode(inboxFollowUp)
}

func enqueueInput(tx *durable.Tx, convID string, state *persistedState, mode inboxMode, input QueuedMessage) error {
	hash, err := hashTurnMessage(input.Message)
	if err != nil {
		return err
	}
	sub, err := tx.PutSubmission(durable.TurnSubmission{
		ConversationID: convID, TurnKey: inboxKeyPrefix + "input:" + rand.Text(),
		Kind: durable.SubmissionKindInput, Status: durable.SubmissionQueued, InputHash: hash,
	})
	if err != nil {
		return err
	}
	state.Inbox = append(state.Inbox, inboxItem{SubmissionID: sub.ID, Mode: mode, Input: &input})
	return putStateConv(tx, convID, *state)
}

// enqueueWrite records the compaction write of taskID as a queued inbox item
// and reports the resulting submission id plus whether this call created it.
func enqueueWrite(tx *durable.Tx, convID string, state *persistedState, taskID durable.TaskID, write compactionWrite) (int64, bool, error) {
	key := fmt.Sprintf("%swrite:%d", inboxKeyPrefix, taskID)
	if existing, err := tx.FindSubmissionByKey(convID, key); err == nil {
		return existing.ID, false, nil
	} else if !errors.Is(err, durable.ErrNotFound) {
		return 0, false, err
	}
	sub, err := tx.PutSubmission(durable.TurnSubmission{
		ConversationID: convID, TurnKey: key, Kind: durable.SubmissionKindWrite, Status: durable.SubmissionQueued,
	})
	if err != nil {
		return 0, false, err
	}
	state.Inbox = append(state.Inbox, inboxItem{SubmissionID: sub.ID, Mode: inboxWrite, Write: &write})
	return sub.ID, true, putStateConv(tx, convID, *state)
}

func withdrawQueuedInputs(tx *durable.Tx, convID string, state *persistedState, reason string) error {
	kept := state.Inbox[:0]
	for _, item := range state.Inbox {
		if item.Mode == inboxWrite || item.Input.OnAbort == QueueOnAbortKeep {
			kept = append(kept, item)
			continue
		}
		sub, err := queuedReceipt(tx, convID, item)
		if err != nil {
			return err
		}
		sub.Status, sub.Error = durable.SubmissionWithdrawn, reason
		if _, err := tx.UpdateSubmission(sub); err != nil {
			return err
		}
	}
	clear(state.Inbox[len(kept):])
	state.Inbox = kept
	return nil
}

func queuedReceipt(tx *durable.Tx, convID string, item inboxItem) (durable.TurnSubmission, error) {
	sub, err := tx.SubmissionByID(item.SubmissionID)
	if err != nil {
		return sub, err
	}
	kind := durable.SubmissionKindInput
	if item.Mode == inboxWrite {
		kind = durable.SubmissionKindWrite
	}
	if sub.ConversationID != convID || sub.Status != durable.SubmissionQueued || sub.Kind != kind ||
		sub.IsPrimary || sub.GenerationID != 0 || sub.PlacedEntryID != "" {
		return sub, fmt.Errorf("%w: invalid inbox submission %d in %q", durable.ErrConflict, item.SubmissionID, convID)
	}
	return sub, nil
}

func attachQueuedInput(tx *durable.Tx, convID string, item inboxItem, generation durable.TaskID, entryID string, primary bool) (durable.TurnSubmission, error) {
	sub, err := queuedReceipt(tx, convID, item)
	if err != nil {
		return sub, err
	}
	sub.GenerationID, sub.Status, sub.IsPrimary = generation, durable.SubmissionRunning, primary
	sub.UserEntryID, sub.PlacedEntryID = entryID, entryID
	return tx.UpdateSubmission(sub)
}

type compactionWrite struct {
	Tail   string           `json:"tail"`
	Reason string           `json:"reason"`
	Entry  transcript.Entry `json:"entry"`
}

const staleCompaction = "compaction selection is stale"

type compactionPlacement struct {
	write    compactionWrite
	messages []agent.Message
}

func (p compactionPlacement) event() agent.Event {
	entry := p.write.Entry
	event := agent.Event{Type: agent.EventCompactionEnd, Reason: p.write.Reason, Background: true, Usage: entry.Usage}
	if p.messages == nil {
		event.Error = staleCompaction
		return event
	}
	event.EntryID, event.StopReason = entry.ID, entry.StopReason
	// The background write is placed without a projected message list when it
	// only carries the summary, so fall back to the entry's own summary text.
	if len(p.messages) > 0 {
		event.Message = &p.messages[0]
	} else if entry.Compaction != nil {
		message := entry.Compaction.Message()
		event.Message = &message
	}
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
	Selected             []inboxItem
	Entries              []transcript.Entry
	HasWork, MaxTurnsHit bool
}

// placeInbox applies the unified per-conversation compaction write placement
// and queued input selection rules inside an open durable transaction.
func placeInbox(ctx context.Context, tx *durable.Tx, convID string, state *persistedState, opts inboxOptions) (inboxResult, error) {
	var res inboxResult
	if (opts.Boundary == boundaryRestore || opts.Boundary == boundaryIdleFlush) && state.Active != 0 {
		return res, nil
	}
	if opts.Boundary == boundaryAdmitQueued && !state.hasQueuedInput() {
		return res, nil
	}
	if state.hasInboxMode(inboxWrite) {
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
		for _, item := range state.Inbox {
			if item.Mode != inboxWrite {
				continue
			}
			sub, err := queuedReceipt(tx, convID, item)
			if err != nil {
				return res, err
			}
			write := item.Write
			placement := compactionPlacement{write: *write}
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
				sub.Status, sub.PlacedEntryID = durable.SubmissionCompleted, entry.ID
			} else {
				sub.Status, sub.Error = durable.SubmissionStale, staleCompaction
			}
			if _, err := tx.UpdateSubmission(sub); err != nil {
				return res, err
			}
			res.Placements = append(res.Placements, placement)
		}
		state.Inbox = slices.DeleteFunc(state.Inbox, func(item inboxItem) bool { return item.Mode == inboxWrite })
		if err := putStateConv(tx, convID, *state); err != nil {
			return res, err
		}
	}
	switch opts.Boundary {
	case boundaryTurnAdvance:
		if convID == durable.RootConversationID {
			// Steering is absorbed by the running generation; a queued root
			// follow-up is a separate generation so that its later failure can
			// never re-settle the answer this generation already produced.
			res.HasWork = state.hasInboxMode(inboxSteer) || opts.ContinueTools
		} else {
			// A child follow-up carries the [subagent_result] of the delegation the
			// parent is currently waiting for, so it stays inside this generation
			// (bounded by MaxTurns).
			res.HasWork = state.hasQueuedInput() || opts.ContinueTools
		}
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
	mode, count := inboxFollowUp, opts.FollowUpMode
	if state.hasInboxMode(inboxSteer) {
		mode, count = inboxSteer, opts.SteeringMode
	} else if opts.Boundary == boundaryTurnAdvance && (opts.ContinueTools || convID == durable.RootConversationID) {
		// Keep the root follow-up queued; the next generation admits it through
		// boundaryAdmitQueued with its own primary receipt.
		return res, nil
	}
	state.Inbox = slices.DeleteFunc(state.Inbox, func(item inboxItem) bool {
		if item.Mode != mode || (count != sdk.QueueAll && len(res.Selected) > 0) {
			return false
		}
		res.Selected = append(res.Selected, item)
		return true
	})
	if opts.Boundary == boundaryTurnAdvance {
		for _, item := range res.Selected {
			entry := transcript.MessageEntry(item.Input.Message)
			if err := appendEntryConv(tx, convID, state, &entry); err != nil {
				return res, err
			}
			if _, err := attachQueuedInput(tx, convID, item, state.Active, entry.ID, false); err != nil {
				return res, err
			}
			res.Entries = append(res.Entries, entry)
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
		s.emitCompactionEvent(p.event())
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

func (s *Session) flushIdleWrites(ctx context.Context) ([]compactionPlacement, error) {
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
