package durablesession

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func openInboxTestSession(t *testing.T, prov agent.Provider) (*Session, string) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	path := filepath.Join(t.TempDir(), "inbox.sqlite")
	s, err := Open(t.Context(), path, sdk.Config{Model: "m", Provider: prov})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, path
}

func seedInboxHistory(t *testing.T, s *Session, convID string) (firstID, tailID string) {
	t.Helper()
	if err := s.rt.Transaction(t.Context(), func(tx *durable.Tx) error {
		if convID != durable.RootConversationID {
			if err := tx.EnsureConversation(durable.Conversation{
				ID: convID, ParentID: durable.RootConversationID, Kind: "subagent", Status: "active",
			}); err != nil {
				return err
			}
		}
		state, err := readStateConv(tx, convID)
		if err != nil {
			return err
		}
		e1 := transcript.MessageEntry(textMessage("user", "u1"))
		e2 := transcript.MessageEntry(textMessage("assistant", "a1"))
		e3 := transcript.MessageEntry(textMessage("user", "u2"))
		for _, e := range []*transcript.Entry{&e1, &e2, &e3} {
			if err := appendEntryConv(tx, convID, &state, e); err != nil {
				return err
			}
		}
		firstID, tailID = e2.ID, e3.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return firstID, tailID
}

func makeCompactionWrite(tail, firstKept, summary string) compactionWrite {
	entry := transcript.Entry{
		ID:         "cmp-" + summary,
		Type:       transcript.EntryCompaction,
		Compaction: &transcript.Compaction{FirstKeptID: firstKept, Summary: summary},
	}
	return compactionWrite{TaskID: 1, Tail: tail, Reason: "threshold", Entry: entry}
}

func TestPlaceInboxBoundaries(t *testing.T) {
	prov := whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	})
	cases := []struct {
		name           string
		convID         string
		active         durable.TaskID
		turnCount      int
		steer          []QueuedMessage
		followUp       []QueuedMessage
		addValidWrite  bool
		addStaleWrite  bool
		opts           inboxOptions
		wantPlaced     int
		wantStale      int
		wantSelected   int
		wantAppended   int
		wantHasWork    bool
		wantMaxTurns   bool
		wantSteerLeft  int
		wantFollowLeft int
		wantWritesLeft int
	}{
		{
			name:          "background_write_valid_and_stale",
			convID:        durable.RootConversationID,
			steer:         []QueuedMessage{{Message: textMessage("user", "s1")}},
			addValidWrite: true,
			addStaleWrite: true,
			opts:          inboxOptions{Boundary: boundaryBackgroundWrite},
			wantPlaced:    1, wantStale: 1, wantSteerLeft: 1,
		},
		{
			name:           "idle_flush_skips_when_busy",
			convID:         durable.RootConversationID,
			active:         42,
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryIdleFlush},
			wantWritesLeft: 1,
		},
		{
			name:           "restore_skips_when_busy",
			convID:         durable.RootConversationID,
			active:         42,
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryRestore},
			wantWritesLeft: 1,
		},
		{
			name:          "restore_places_when_idle",
			convID:        durable.RootConversationID,
			addValidWrite: true,
			opts:          inboxOptions{Boundary: boundaryRestore},
			wantPlaced:    1,
		},
		{
			name:           "child_settle_places_write_keeps_failed_user_queue",
			convID:         "child-1",
			active:         9,
			steer:          []QueuedMessage{{Message: textMessage("user", "s1")}},
			followUp:       []QueuedMessage{{Message: textMessage("user", "f1"), OnAbort: QueueOnAbortKeep}},
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryChildSettle},
			wantPlaced:     1,
			wantSteerLeft:  1,
			wantFollowLeft: 1,
		},
		{
			name:           "turn_advance_steer_before_tools_and_followup",
			convID:         durable.RootConversationID,
			active:         7,
			steer:          []QueuedMessage{{Message: textMessage("user", "s1")}, {Message: textMessage("user", "s2")}},
			followUp:       []QueuedMessage{{Message: textMessage("user", "f1")}},
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryTurnAdvance, SteeringMode: sdk.QueueOne, FollowUpMode: sdk.QueueOne, ContinueTools: true},
			wantPlaced:     1,
			wantSelected:   1,
			wantAppended:   1,
			wantHasWork:    true,
			wantSteerLeft:  1,
			wantFollowLeft: 1,
		},
		{
			name:           "turn_advance_max_turns_preserves_keep_queue",
			convID:         durable.RootConversationID,
			active:         7,
			turnCount:      2,
			followUp:       []QueuedMessage{{Message: textMessage("user", "keep-msg"), OnAbort: QueueOnAbortKeep}},
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryTurnAdvance, FollowUpMode: sdk.QueueAll, MaxTurns: 2},
			wantPlaced:     1,
			wantHasWork:    true,
			wantMaxTurns:   true,
			wantFollowLeft: 1,
		},
		{
			name:           "admit_queued_empty_does_not_touch_writes",
			convID:         durable.RootConversationID,
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryAdmitQueued, SteeringMode: sdk.QueueOne, FollowUpMode: sdk.QueueAll},
			wantWritesLeft: 1,
		},
		{
			name:          "admit_queued_places_write_and_takes_followup_all",
			convID:        durable.RootConversationID,
			followUp:      []QueuedMessage{{Message: textMessage("user", "f1")}, {Message: textMessage("user", "f2")}},
			addValidWrite: true,
			opts:          inboxOptions{Boundary: boundaryAdmitQueued, SteeringMode: sdk.QueueOne, FollowUpMode: sdk.QueueAll},
			wantPlaced:    1,
			wantSelected:  2,
			wantHasWork:   true,
		},
		{
			name:           "admit_retry_places_write_without_consuming_queue",
			convID:         durable.RootConversationID,
			followUp:       []QueuedMessage{{Message: textMessage("user", "f1")}},
			addValidWrite:  true,
			opts:           inboxOptions{Boundary: boundaryAdmitRetry},
			wantPlaced:     1,
			wantFollowLeft: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := openInboxTestSession(t, prov)
			firstID, tailID := seedInboxHistory(t, s, tc.convID)

			var res inboxResult
			var after persistedState
			if err := s.rt.Transaction(t.Context(), func(tx *durable.Tx) error {
				state, err := readStateConv(tx, tc.convID)
				if err != nil {
					return err
				}
				state.Active = tc.active
				state.TurnCount = tc.turnCount
				state.Steer = tc.steer
				state.FollowUp = tc.followUp
				if tc.addValidWrite {
					state.CompactionWrites = append(state.CompactionWrites, makeCompactionWrite(tailID, firstID, "valid"))
				}
				if tc.addStaleWrite {
					state.CompactionWrites = append(state.CompactionWrites, makeCompactionWrite("missing-tail", firstID, "stale"))
				}
				res, err = placeInbox(t.Context(), tx, tc.convID, &state, tc.opts)
				after = state
				return err
			}); err != nil {
				t.Fatalf("placeInbox failed: %v", err)
			}

			if res.Placed != tc.wantPlaced || res.Stale != tc.wantStale ||
				len(res.Selected) != tc.wantSelected || len(res.Entries) != tc.wantAppended ||
				res.HasWork != tc.wantHasWork || res.MaxTurnsHit != tc.wantMaxTurns ||
				len(after.Steer) != tc.wantSteerLeft || len(after.FollowUp) != tc.wantFollowLeft ||
				len(after.CompactionWrites) != tc.wantWritesLeft {
				t.Fatalf("got res=%+v after(steer=%d follow=%d writes=%d), want placed=%d stale=%d sel=%d app=%d work=%v max=%v steer=%d follow=%d writes=%d",
					res, len(after.Steer), len(after.FollowUp), len(after.CompactionWrites),
					tc.wantPlaced, tc.wantStale, tc.wantSelected, tc.wantAppended,
					tc.wantHasWork, tc.wantMaxTurns, tc.wantSteerLeft, tc.wantFollowLeft, tc.wantWritesLeft)
			}
			if wantIDs := tc.wantPlaced + tc.wantAppended; len(res.EntryIDs) != wantIDs {
				t.Fatalf("len(EntryIDs)=%d, want %d", len(res.EntryIDs), wantIDs)
			}
		})
	}
}

func TestInboxAbortPrunesNormalAndKeepsFollowUpKeep(t *testing.T) {
	state := persistedState{
		Steer: []QueuedMessage{
			{Message: textMessage("user", "drop-steer")},
			{Message: textMessage("user", "keep-steer"), OnAbort: QueueOnAbortKeep},
		},
		FollowUp: []QueuedMessage{
			{Message: textMessage("user", "drop-follow")},
			{Message: textMessage("user", "keep-follow"), OnAbort: QueueOnAbortKeep},
		},
	}
	state.pruneAbortedQueues()
	if len(state.Steer) != 1 || state.Steer[0].Content[0].Text != "keep-steer" ||
		len(state.FollowUp) != 1 || state.FollowUp[0].Content[0].Text != "keep-follow" {
		t.Fatalf("unexpected pruned queues: steer=%+v follow=%+v", state.Steer, state.FollowUp)
	}
}

func TestPromptWithKeyConflictAndChildIndependentPlacement(t *testing.T) {
	prov := whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	})
	s, path := openInboxTestSession(t, prov)
	ctx := t.Context()

	if _, err := s.PromptWithKey(ctx, "k1", "hello"); err != nil {
		t.Fatal(err)
	}
	rootFirst, rootTail := seedInboxHistory(t, s, durable.RootConversationID)
	childFirst, childTail := seedInboxHistory(t, s, "child-indep")

	// Queue pending writes on both root and child, plus a follow-up on root.
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		for _, item := range []struct{ convID, first, tail, name string }{
			{durable.RootConversationID, rootFirst, rootTail, "root"},
			{"child-indep", childFirst, childTail, "child"},
		} {
			st, err := readStateConv(tx, item.convID)
			if err != nil {
				return err
			}
			st.CompactionWrites = append(st.CompactionWrites, makeCompactionWrite(item.tail, item.first, item.name))
			if item.convID == durable.RootConversationID {
				st.FollowUp = append(st.FollowUp, QueuedMessage{Message: textMessage("user", "queued"), OnAbort: QueueOnAbortKeep})
			}
			if err := putStateConv(tx, item.convID, st); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snapBefore, err := ReadTranscriptSnapshot(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	// Conflicting replay on k1 must reject without touching root writes or queue.
	if _, err := s.PromptWithKey(ctx, "k1", "different"); !errors.Is(err, durable.ErrConflict) {
		t.Fatalf("conflict err=%v, want ErrConflict", err)
	}
	// Duplicate replay of terminal k1 must not touch root writes or queue.
	if _, err := s.PromptWithKey(ctx, "k1", "hello"); err != nil {
		t.Fatalf("idempotent replay err=%v", err)
	}
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		st, err := readState(tx)
		if err != nil {
			return err
		}
		if len(st.CompactionWrites) != 1 || len(st.FollowUp) != 1 {
			t.Fatalf("replay/conflict mutated root inbox: writes=%d follow=%d", len(st.CompactionWrites), len(st.FollowUp))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Child turn admission places only the child's write, leaving root's untouched.
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := s.SubmitChildTurnTx(tx, ChildTurnRequest{
			ConversationID: "child-indep", TurnKey: "ck1", Prompt: "child go",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		rootState, err := readState(tx)
		if err != nil {
			return err
		}
		childState, err := readStateConv(tx, "child-indep")
		if err != nil {
			return err
		}
		if len(rootState.CompactionWrites) != 1 || len(childState.CompactionWrites) != 0 {
			t.Fatalf("independent placement broken: rootWrites=%d childWrites=%d",
				len(rootState.CompactionWrites), len(childState.CompactionWrites))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snapAfterChild, err := ReadTranscriptSnapshot(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if snapAfterChild.WatermarkSeq != snapBefore.WatermarkSeq || len(snapAfterChild.Entries) != len(snapBefore.Entries) {
		t.Fatalf("child placement changed root snapshot: before=(seq=%d entries=%d) after=(seq=%d entries=%d)",
			snapBefore.WatermarkSeq, len(snapBefore.Entries), snapAfterChild.WatermarkSeq, len(snapAfterChild.Entries))
	}
}
