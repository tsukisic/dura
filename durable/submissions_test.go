package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func submissionWaiter() TaskDefinition {
	return TaskDefinition{Kind: "waiter", Version: 1, InitialPhase: "park", Phases: map[string]PhaseFunc{
		"park": func(ctx context.Context, task *TaskContext) error {
			return task.Commit(ctx, func(tx *Tx) error {
				return tx.Sleep("finish", nil, time.Time{}, "settled")
			})
		},
		"finish": func(ctx context.Context, task *TaskContext) error {
			wake := task.Task().Wake
			if wake == nil || wake.Signal != "settled" {
				return errors.New("waiter did not wake on the settled signal")
			}
			var settled SubmissionSettled
			if err := json.Unmarshal(wake.Value, &settled); err != nil {
				return err
			}
			if settled.TurnKey != "turn-1" || settled.Status != SubmissionCompleted {
				return errors.New("waiter received an unexpected settlement payload")
			}
			return task.Commit(ctx, func(tx *Tx) error { return tx.Complete(nil) })
		},
	}}
}

func registerNoopGen(t *testing.T, r *Runtime) {
	t.Helper()
	if err := r.Register(TaskDefinition{
		Kind: "generation", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{
			"run": func(ctx context.Context, task *TaskContext) error {
				return task.Commit(ctx, func(tx *Tx) error { return tx.Complete(nil) })
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSettleSubmissionNotifiesWaiterBeforeItSleeps(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	r, err := Open(filepath.Join(t.TempDir(), "submissions-early.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	if err := r.Register(submissionWaiter()); err != nil {
		t.Fatal(err)
	}
	registerNoopGen(t, r)

	var waiter, generation TaskID
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		waiter, err = tx.Submit(Submission{Kind: "waiter", Version: 1})
		if err != nil {
			return err
		}
		generation, err = tx.Submit(Submission{Kind: "generation", Version: 1})
		if err != nil {
			return err
		}
		_, err = tx.PutSubmission(TurnSubmission{
			TurnKey:      "turn-1",
			InputHash:    "hash",
			GenerationID: generation,
			UserEntryID:  "e1",
			NotifyTaskID: waiter,
			NotifyKey:    "settled",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// The signal lands before the waiter ever parks.
	var settled TurnSubmission
	var changed bool
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		settled, changed, err = tx.SettleSubmission(generation, SubmissionCompleted, "e9", "")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !changed || settled.Status != SubmissionCompleted || settled.AnswerEntryID != "e9" {
		t.Fatalf("unexpected settlement: changed=%v sub=%+v", changed, settled)
	}

	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetTask(ctx, waiter)
	if err != nil || got.Status != Completed {
		t.Fatalf("waiter did not wake from the early signal: %+v, %v", got, err)
	}
}

func TestSubmissionItemsSettleWithPrimaryReceipt(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "items.sqlite")
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	registerNoopGen(t, r)
	if err := r.Register(submissionWaiter()); err != nil {
		t.Fatal(err)
	}
	var gen, waiter TaskID
	var primary, queued TurnSubmission
	transact := func(fn func(*Tx) error) {
		t.Helper()
		if err := r.Transaction(ctx, fn); err != nil {
			t.Fatal(err)
		}
	}
	transact(func(tx *Tx) error {
		var err error
		waiter, err = tx.Submit(Submission{Kind: "waiter", Version: 1})
		if err != nil {
			return err
		}
		gen, err = tx.Submit(Submission{Kind: "generation", Version: 1})
		if err != nil {
			return err
		}
		for _, sub := range []TurnSubmission{
			{TurnKey: "previous", Kind: SubmissionKindInput, IsPrimary: true, Status: SubmissionCompleted},
			{TurnKey: "turn-1", Kind: SubmissionKindInput, IsPrimary: true, GenerationID: gen, NotifyTaskID: waiter, NotifyKey: "settled"},
			{TurnKey: "queued", Kind: SubmissionKindInput, Status: SubmissionQueued},
			{TurnKey: "attached", Kind: SubmissionKindInput, GenerationID: gen, NotifyTaskID: waiter, NotifyKey: "aux"},
			{TurnKey: "write", Kind: SubmissionKindWrite, Status: SubmissionQueued},
			{TurnKey: "stale", Kind: SubmissionKindInput, GenerationID: gen, Status: SubmissionStale},
		} {
			stored, err := tx.PutSubmission(sub)
			if err != nil {
				return err
			}
			switch sub.TurnKey {
			case "turn-1":
				primary = stored
			case "queued":
				queued = stored
			}
		}
		return nil
	})

	transact(func(tx *Tx) error {
		items, err := tx.QueuedSubmissions("")
		if err != nil || len(items) != 2 || items[0].ID != queued.ID || items[1].Kind != SubmissionKindWrite {
			t.Fatalf("queued items: %+v, %v", items, err)
		}
		queued.GenerationID, queued.Status, queued.PlacedEntryID, queued.Routed = gen, SubmissionRunning, "placed", true
		got, err := tx.UpdateSubmission(queued)
		if err != nil || got.ID != queued.ID || got.AdmittedSeq != queued.AdmittedSeq ||
			got.CommitSeq <= got.AdmittedSeq || got.PlacedEntryID != "placed" || !got.Routed {
			t.Fatalf("updated item: %+v, %v", got, err)
		}
		latest, err := tx.LatestSubmission("")
		if err != nil || latest.ID != primary.ID {
			t.Fatalf("latest turn: %+v, %v", latest, err)
		}
		if _, err := tx.SubscribeSubmission("", "attached", waiter, "aux"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("subscribed to an attached item: %v", err)
		}
		for _, sub := range []TurnSubmission{
			{TurnKey: "other-primary", Kind: SubmissionKindInput, IsPrimary: true, GenerationID: gen},
			{TurnKey: "write-primary", Kind: SubmissionKindWrite, IsPrimary: true},
			{TurnKey: "write-with-generation", Kind: SubmissionKindWrite, GenerationID: gen},
			{TurnKey: "stale", Kind: SubmissionKindInput, GenerationID: gen, Status: SubmissionRunning},
		} {
			if _, err := tx.PutSubmission(sub); err == nil {
				t.Fatalf("invalid submission accepted: %+v", sub)
			}
		}
		return nil
	})

	if err := ReadRecentConversationSnapshot(ctx, path, "", func(view ConversationSnapshot) error {
		items := view.Submissions
		if len(items) != 2 || items[0].TurnKey != "previous" || items[1].ID != primary.ID {
			t.Fatalf("latest two turns: %+v", items)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	settle := func(tx *Tx) error {
		got, changed, err := tx.SettleGenerationSubmissions(gen, SubmissionCompleted, "answer", "")
		if err != nil || !changed || got.ID != primary.ID {
			t.Fatalf("primary settlement: %+v, changed=%t, %v", got, changed, err)
		}
		items, err := tx.GenerationSubmissions(gen)
		if err != nil || len(items) != 4 {
			t.Fatalf("generation items: %+v, %v", items, err)
		}
		for _, item := range items[:3] {
			if item.Status != SubmissionCompleted || item.AnswerEntryID != "answer" ||
				item.CommitSeq != got.CommitSeq || item.AdmittedSeq != primary.AdmittedSeq {
				t.Fatalf("item did not settle with primary: %+v", item)
			}
		}
		if items[3].Status != SubmissionStale || items[3].CommitSeq != primary.AdmittedSeq {
			t.Fatalf("terminal item overwritten: %+v", items[3])
		}
		return nil
	}
	rollback := errors.New("rollback generation settlement")
	if err := r.Transaction(ctx, func(tx *Tx) error {
		if err := settle(tx); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	transact(func(tx *Tx) error {
		var signals int
		if err := tx.row("SELECT count(*) FROM signals WHERE task_id = ?", waiter).Scan(&signals); err != nil || signals != 0 {
			t.Fatalf("signal survived rollback: %d, %v", signals, err)
		}
		return settle(tx)
	})
	transact(func(tx *Tx) error {
		if _, changed, err := tx.SettleGenerationSubmissions(gen, SubmissionFailed, "", "again"); err != nil || changed {
			t.Fatalf("repeated settlement: changed=%t, %v", changed, err)
		}
		rows, err := tx.query("SELECT key FROM signals WHERE task_id = ?", waiter)
		if err != nil {
			return err
		}
		defer rows.Close()
		var keys []string
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				return err
			}
			keys = append(keys, key)
		}
		if !slices.Equal(keys, []string{"settled"}) {
			t.Fatalf("settlement emitted signals %v", keys)
		}
		return rows.Err()
	})
}

func TestSettleSubmissionIsIdempotentAndUnknownGenerationsAreNoOps(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	r, err := Open(filepath.Join(t.TempDir(), "submissions-idempotent.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	registerNoopGen(t, r)

	var genID TaskID
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		genID, err = tx.Submit(Submission{Kind: "generation", Version: 1})
		if err != nil {
			return err
		}
		_, err = tx.PutSubmission(TurnSubmission{TurnKey: "turn-1", GenerationID: genID})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := r.Transaction(ctx, func(tx *Tx) error {
		if _, _, err := tx.SettleSubmission(0, SubmissionCompleted, "e0", ""); err == nil {
			return errors.New("settling generation 0 must be rejected")
		}
		sub, changed, err := tx.SettleSubmission(999, SubmissionCompleted, "e1", "")
		if err != nil || changed || sub.ID != 0 {
			return errors.New("settling an unknown generation must be a no-op")
		}
		first, changed, err := tx.SettleSubmission(genID, SubmissionFailed, "e1", "boom")
		if err != nil || !changed || first.Status != SubmissionFailed || first.Error != "boom" {
			return errors.New("first settlement must apply")
		}
		again, changed, err := tx.SettleSubmission(genID, SubmissionCompleted, "e2", "")
		if err != nil || changed || again.Status != SubmissionFailed || again.AnswerEntryID != "e1" || again.Error != "boom" {
			return errors.New("repeated settlement must be idempotent")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, _, err := tx.SettleSubmission(genID, SubmissionRunning, "", "")
		if err == nil {
			return errors.New("a non-terminal status must be rejected")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Duplicate generation binding across two turn keys and cross-conversation binding must fail.
	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.PutSubmission(TurnSubmission{TurnKey: "turn-dup", GenerationID: genID})
		return err
	}); err == nil {
		t.Fatal("binding same generation to a second turn key must fail")
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		if err := tx.EnsureConversation(Conversation{ID: "child-1", ParentID: RootConversationID, Kind: "child"}); err != nil {
			return err
		}
		childGen, err := tx.Submit(Submission{Kind: "generation", Version: 1, ConversationID: "child-1"})
		if err != nil {
			return err
		}
		_, err = tx.PutSubmission(TurnSubmission{ConversationID: RootConversationID, TurnKey: "cross-conv", GenerationID: childGen})
		return err
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("cross-conversation generation binding error = %v, want ErrConflict", err)
	}
}

func TestSettleSubmissionSurvivesUnavailableNotifyTask(t *testing.T) {
	cases := []struct {
		name      string
		cancel    bool
		notifyID  TaskID
		settleAs  SubmissionStatus
		answerID  string
		errDetail string
	}{
		{name: "closed_waiter", cancel: true, settleAs: SubmissionCompleted, answerID: "e1"},
		{name: "missing_waiter", notifyID: 4242, settleAs: SubmissionCanceled, errDetail: "aborted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx := t.Context()
			r, err := Open(filepath.Join(t.TempDir(), "submissions-"+tc.name+".sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Errorf("close runtime: %v", err)
				}
			})
			registerNoopGen(t, r)
			if tc.cancel {
				if err := r.Register(submissionWaiter()); err != nil {
					t.Fatal(err)
				}
			}
			var waiter, genID TaskID
			if err := r.Transaction(ctx, func(tx *Tx) error {
				var err error
				waiter = tc.notifyID
				if tc.cancel {
					waiter, err = tx.Submit(Submission{Kind: "waiter", Version: 1})
					if err != nil {
						return err
					}
				}
				genID, err = tx.Submit(Submission{Kind: "generation", Version: 1})
				if err != nil {
					return err
				}
				_, err = tx.PutSubmission(TurnSubmission{
					TurnKey: "turn-1", GenerationID: genID, NotifyTaskID: waiter, NotifyKey: "settled",
				})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if tc.cancel {
				if err := r.Transaction(ctx, func(tx *Tx) error { return tx.Cancel(waiter, "stop") }); err != nil {
					t.Fatal(err)
				}
			}
			var settled TurnSubmission
			var changed bool
			if err := r.Transaction(ctx, func(tx *Tx) error {
				var err error
				settled, changed, err = tx.SettleSubmission(genID, tc.settleAs, tc.answerID, tc.errDetail)
				return err
			}); err != nil {
				t.Fatalf("unavailable notify task must not block settlement: %v", err)
			}
			if !changed || settled.Status != tc.settleAs {
				t.Fatalf("unexpected settlement: changed=%v sub=%+v", changed, settled)
			}
		})
	}
}

func TestSubmissionGuardsInvalidPrimaryAndSettlementStatus(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	r, err := Open(filepath.Join(t.TempDir(), "submissions-guards.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	registerNoopGen(t, r)
	if err := r.Register(submissionWaiter()); err != nil {
		t.Fatal(err)
	}
	var gen, waiter TaskID
	var running TurnSubmission
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		waiter, err = tx.Submit(Submission{Kind: "waiter", Version: 1})
		if err != nil {
			return err
		}
		gen, err = tx.Submit(Submission{Kind: "generation", Version: 1})
		if err != nil {
			return err
		}
		running, err = tx.PutSubmission(TurnSubmission{
			TurnKey: "turn-1", GenerationID: gen, InputHash: "hash-a", UserEntryID: "u1",
			PlacedEntryID: "u1", NotifyTaskID: waiter, NotifyKey: "settled",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.RunForegroundUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []TurnSubmission{
		{TurnKey: "bad-default-queued", Status: SubmissionQueued},
		{TurnKey: "bad-primary-stale", Kind: SubmissionKindInput, IsPrimary: true, Status: SubmissionStale},
		{TurnKey: "bad-primary-withdrawn", Kind: SubmissionKindInput, IsPrimary: true, Status: SubmissionWithdrawn},
		{TurnKey: "bad-attached-queued", Kind: SubmissionKindInput, GenerationID: gen, Status: SubmissionQueued},
		{TurnKey: "turn-1", Kind: SubmissionKindInput, IsPrimary: true, GenerationID: gen, InputHash: "hash-b", UserEntryID: "u1", PlacedEntryID: "u1"},
		{TurnKey: "turn-1", Kind: SubmissionKindInput, IsPrimary: true, GenerationID: gen, InputHash: "hash-a", UserEntryID: "u2", PlacedEntryID: "u1"},
	} {
		if err := r.Transaction(ctx, func(tx *Tx) error {
			_, err := tx.PutSubmission(invalid)
			return err
		}); !errors.Is(err, ErrConflict) {
			t.Fatalf("PutSubmission(%+v) = %v, want ErrConflict", invalid, err)
		}
	}
	for _, badStatus := range []SubmissionStatus{SubmissionStale, SubmissionWithdrawn, SubmissionQueued} {
		if err := r.Transaction(ctx, func(tx *Tx) error {
			_, _, err := tx.SettleGenerationSubmissions(gen, badStatus, "", "bad")
			return err
		}); err == nil {
			t.Fatalf("SettleGenerationSubmissions(%q) succeeded, want error", badStatus)
		}
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		got, err := tx.SubmissionByKey(RootConversationID, "turn-1")
		if err != nil {
			return err
		}
		if got.Status != SubmissionRunning || got.InputHash != running.InputHash || got.UserEntryID != running.UserEntryID {
			return fmt.Errorf("failed guards mutated primary receipt: %+v", got)
		}
		w, err := tx.GetTask(waiter)
		if err != nil {
			return err
		}
		if w.Status != Sleeping {
			return fmt.Errorf("failed settlement woke waiter: %+v", w)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
