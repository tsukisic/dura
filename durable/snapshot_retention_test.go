package durable_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestSnapshotRetentionOnFlush(t *testing.T) {
	r := openCommitBackend(t, "file", durable.Options{PersistWithin: durable.DeferUntilFlush})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Adopt an existing progress document that has multiple stored revisions.
	def := progressDocument
	putCommitDocument(t, r, def, "first", durable.CommitOptions{})
	putCommitDocument(t, r, def, "second", durable.CommitOptions{})
	base := requireCommitDocument(t, r, def, `"second"`, 2, false)
	watch, err := r.WatchDocument(def, 0)
	if err != nil {
		t.Fatal(err)
	}

	def.History = durable.HistorySnapshot
	putCommitDocument(t, r, def, "third", durable.CommitOptions{Persistence: durable.PersistDeferred})
	requireCommitDocument(t, r, def, `"third"`, 2, true)
	if _, err := r.SnapshotAsOf(ctx, def, base.Commit); err != nil {
		t.Fatalf("stored base while held: %v", err)
	}
	if err := r.FlushDeferred(ctx); err != nil {
		t.Fatal(err)
	}
	for _, revision := range []int64{1, 2} {
		if _, err := r.SnapshotAt(ctx, def, revision); !errors.Is(err, durable.ErrNotFound) {
			t.Fatalf("replaced revision %d: %v", revision, err)
		}
	}
	latest, err := watch.Next(ctx)
	if err != nil || latest.Revision != 3 || latest.Deferred || string(latest.Value) != `"third"` {
		t.Fatalf("watch after flush: %+v, %v", latest, err)
	}
}
