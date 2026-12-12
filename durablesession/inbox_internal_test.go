package durablesession

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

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
	return compactionWrite{Tail: tail, Reason: "threshold", Entry: entry}
}

func TestInboxWriteReceipts(t *testing.T) {
	s, path := openInboxTestSession(t, inboxTestProvider())
	ctx := t.Context()
	convID := durable.RootConversationID
	first, tail := seedInboxHistory(t, s, convID)
	transact := func(fn func(*durable.Tx, *persistedState) error) {
		t.Helper()
		if err := s.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readState(tx)
			if err != nil {
				return err
			}
			return fn(tx, &state)
		}); err != nil {
			t.Fatal(err)
		}
	}
	transact(func(tx *durable.Tx, state *persistedState) error {
		for i, write := range []compactionWrite{
			makeCompactionWrite(tail, first, "valid"),
			makeCompactionWrite(tail, "missing-anchor", "stale"),
		} {
			id := durable.TaskID(i + 1)
			var subID int64
			for _, want := range []bool{true, false} {
				enqueued, added, err := enqueueWrite(tx, convID, state, id, write)
				if err != nil || added != want || enqueued <= 0 {
					t.Fatalf("enqueue write %d: %d, %t, %v (want %t)", id, enqueued, added, err, want)
				}
				if subID != 0 && enqueued != subID {
					t.Fatalf("enqueue write %d re-keyed the submission: %d != %d", id, enqueued, subID)
				}
				subID = enqueued
			}
		}
		state.Active = 42
		for _, boundary := range []inboxBoundary{boundaryIdleFlush, boundaryRestore} {
			res, err := placeInbox(ctx, tx, convID, state, inboxOptions{Boundary: boundary})
			if err != nil || len(res.Placements) != 0 || len(state.Inbox) != 2 {
				t.Fatalf("busy boundary %d: %+v, %v", boundary, res, err)
			}
		}
		return nil
	})
	before, err := ReadTranscriptSnapshot(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	transact(func(tx *durable.Tx, state *persistedState) error {
		queued, err := tx.QueuedSubmissions(convID)
		if err != nil || len(queued) != 2 || queued[0].Status != durable.SubmissionQueued || queued[1].Status != durable.SubmissionQueued {
			t.Fatalf("queued writes: %+v, %v", queued, err)
		}
		res, err := placeInbox(ctx, tx, convID, state, inboxOptions{Boundary: boundaryIdleFlush})
		if err != nil || len(res.Placements) != 2 || len(state.Inbox) != 0 {
			t.Fatalf("placement: %+v, %v", res, err)
		}
		for i, status := range []durable.SubmissionStatus{durable.SubmissionCompleted, durable.SubmissionStale} {
			sub, err := tx.SubmissionByID(queued[i].ID)
			if err != nil || sub.Status != status || sub.Kind != durable.SubmissionKindWrite || sub.IsPrimary ||
				sub.GenerationID != 0 || sub.CommitSeq <= sub.AdmittedSeq || sub.AdmittedSeq != queued[i].AdmittedSeq {
				t.Fatalf("write receipt: %+v, %v", sub, err)
			}
			event := res.Placements[i].event()
			if sub.Error != event.Error || sub.PlacedEntryID != event.EntryID ||
				(status == durable.SubmissionCompleted && sub.PlacedEntryID != "cmp-valid") ||
				(status == durable.SubmissionStale && (sub.Error == "" || sub.PlacedEntryID != "")) {
				t.Fatalf("receipt %+v and event %+v", sub, event)
			}
		}
		return nil
	})
	after, err := ReadTranscriptSnapshot(ctx, path)
	if err != nil || after.WatermarkSeq <= before.WatermarkSeq || len(after.Entries) != len(before.Entries)+1 {
		t.Fatalf("snapshot before=%+v after=%+v err=%v", before, after, err)
	}
}

func inboxTestProvider() agent.Provider {
	return whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	})
}

func TestPromptWithKeyConflictAndChildIndependentPlacement(t *testing.T) {
	s, path := openInboxTestSession(t, inboxTestProvider())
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
			if _, _, err := enqueueWrite(tx, item.convID, &st, 1, makeCompactionWrite(item.tail, item.first, item.name)); err != nil {
				return err
			}
			if item.convID == durable.RootConversationID {
				if err := enqueueInput(tx, item.convID, &st, inboxFollowUp, QueuedMessage{
					Message: textMessage("user", "queued"), OnAbort: QueueOnAbortKeep,
				}); err != nil {
					return err
				}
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
		if len(st.Inbox) != 2 || st.Inbox[0].Mode != inboxWrite || st.Inbox[1].Mode != inboxFollowUp {
			t.Fatalf("replay/conflict mutated root inbox: %+v", st.Inbox)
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
		if !rootState.hasInboxMode(inboxWrite) || len(childState.Inbox) != 0 {
			t.Fatalf("independent placement broken: root=%+v child=%+v", rootState.Inbox, childState.Inbox)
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

func TestInboxWithdrawalKeepsProtectedInputs(t *testing.T) {
	for _, reason := range []string{"queue cleared", "aborted"} {
		t.Run(reason, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			entered := make(chan struct{})
			s, _ := openInboxTestSession(t, whiteboxProvider(
				func(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
					close(entered)
					<-ctx.Done()
					return agent.Reply{}, ctx.Err()
				},
			))
			done := make(chan error, 1)
			go func() { done <- s.Prompt(ctx, "active") }()
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-entered:
			}
			if err := s.Steer("clear steer"); err != nil {
				t.Fatal(err)
			}
			if err := s.FollowUp("clear follow-up"); err != nil {
				t.Fatal(err)
			}
			if err := s.FollowUpKeep(textMessage("user", "keep")); err != nil {
				t.Fatal(err)
			}
			if reason == "queue cleared" {
				if _, err := s.Queue(ctx, true); err != nil {
					t.Fatal(err)
				}
			} else {
				s.Abort()
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("abort = %v", err)
					}
				}
			}
			if err := s.Transaction(ctx, func(tx *durable.Tx) error {
				subs, err := tx.Submissions(durable.RootConversationID)
				if err != nil {
					return err
				}
				if len(subs) != 4 || !subs[0].IsPrimary || subs[3].Status != durable.SubmissionQueued {
					return fmt.Errorf("unexpected receipts: %+v", subs)
				}
				for _, sub := range subs[1:3] {
					if sub.Status != durable.SubmissionWithdrawn || sub.Error != reason || sub.GenerationID != 0 ||
						sub.Kind != durable.SubmissionKindInput || sub.IsPrimary || sub.CommitSeq != subs[1].CommitSeq {
						return fmt.Errorf("invalid withdrawal receipt: %+v", sub)
					}
				}
				state, err := readState(tx)
				if err != nil {
					return err
				}
				if len(state.Inbox) != 1 || state.Inbox[0].SubmissionID != subs[3].ID {
					return fmt.Errorf("retained inbox: %+v", state.Inbox)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if reason == "queue cleared" {
				cancel()
				<-done
			}
		})
	}
}

func TestEnqueueWriteReportsSubmissionID(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	s, _ := openInboxTestSession(t, inboxTestProvider())
	convID := durable.RootConversationID
	first, tail := seedInboxHistory(t, s, convID)
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		// Push the submission sequence ahead of the task sequence so an aliased
		// task id can never masquerade as the write's submission id.
		for i := 0; i < 3; i++ {
			if _, err := tx.PutSubmission(durable.TurnSubmission{
				ConversationID: convID, TurnKey: fmt.Sprintf("padding:%d", i),
				Kind: durable.SubmissionKindWrite, Status: durable.SubmissionCompleted,
			}); err != nil {
				return err
			}
		}
		taskID, err := tx.Submit(durable.Submission{Key: "compaction-task", Kind: compactionKind, Version: compactionV1})
		if err != nil {
			return err
		}
		state, err := readState(tx)
		if err != nil {
			return err
		}
		write := makeCompactionWrite(tail, first, "valid")
		subID, added, err := enqueueWrite(tx, convID, &state, taskID, write)
		if err != nil || !added || subID <= 0 {
			t.Fatalf("enqueue write = %d, %t, %v", subID, added, err)
		}
		if subID == int64(taskID) {
			t.Fatalf("write submission id aliased compaction task id %d", taskID)
		}
		replay, replayed, err := enqueueWrite(tx, convID, &state, taskID, write)
		if err != nil || replayed || replay != subID {
			t.Fatalf("idempotent enqueue write = %d, %t, %v (want %d)", replay, replayed, err, subID)
		}
		sub, err := tx.FindSubmissionByKey(convID, fmt.Sprintf("%swrite:%d", inboxKeyPrefix, taskID))
		if err != nil || sub.ID != subID || sub.ConversationID != convID {
			t.Fatalf("write submission = %+v, %v", sub, err)
		}
		if len(state.Inbox) != 1 || state.Inbox[0].SubmissionID != subID {
			t.Fatalf("inbox item = %+v", state.Inbox)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
