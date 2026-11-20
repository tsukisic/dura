package durable_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

func TestTaskGraphAndCommitCursorAcrossReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "graph.sqlite")
	r := openRuntime(t, path)

	until := time.Now().Add(time.Hour).UTC()
	child := durable.TaskDefinition{Kind: "child", Version: 1, InitialPhase: "park",
		Phases: map[string]durable.PhaseFunc{
			"park": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Sleep("finish", nil, until, "finish")
				})
			},
			"finish": finishTask,
		}}
	parent := durable.TaskDefinition{Kind: "parent", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					id, err := tx.Child(durable.Submission{Key: "child", Kind: "child", Version: 1})
					if err != nil {
						return err
					}
					return tx.Wait("finish", nil, id)
				})
			},
			"finish": finishTask,
		}}
	register(t, r, parent, child)
	watch, err := r.WatchTaskGraph(ctx)
	if err != nil {
		t.Fatal(err)
	}
	commits, err := r.ObserveCommits(ctx)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := watch.Next(ctx)
	if err != nil || len(initial.Tasks) != 0 {
		t.Fatalf("initial graph: %+v, %v", initial, err)
	}

	rollback := errors.New("rollback")
	err = r.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.Submit(durable.Submission{Kind: parent.Kind, Version: 1}); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if seq, err := r.LatestCommit(ctx); seq != 0 || err != nil {
		t.Fatalf("sequence after rollback: %d, %v", seq, err)
	}
	root, err := r.Submit(ctx, durable.Submission{Kind: parent.Kind, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	publication, err := commits.Next(ctx)
	if err != nil || publication.Seq != 1 || !slices.Equal(publication.Tasks, []durable.TaskID{root}) {
		t.Fatalf("submit publication: %+v, %v", publication, err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	graph, err := watch.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	node := graph.Tasks[root]
	if len(graph.Tasks) != 2 || node.Status != durable.Waiting || len(node.On) != 1 {
		t.Fatalf("waiting parent: %+v", graph)
	}
	id := node.On[0]
	if parked := graph.Tasks[id]; parked.Owner != root || parked.Status != durable.Sleeping ||
		!parked.Until.Equal(until) || !slices.Equal(parked.Signals, []string{"finish"}) {
		t.Fatalf("sleeping child: %+v", parked)
	}
	graph.Tasks[root].On[0] = 0
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Next(ctx); !errors.Is(err, durable.ErrClosed) {
		t.Fatalf("closed graph: %v", err)
	}

	r = openRuntime(t, path)
	watch, err = r.WatchTaskGraph(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := watch.Next(ctx)
	if err != nil || reopened.Commit != graph.Commit || reopened.Tasks[id].Blocked != durable.TaskGraphMissingTask ||
		!slices.Equal(reopened.Tasks[root].On, []durable.TaskID{id}) {
		t.Fatalf("reopened graph: %+v, %v", reopened, err)
	}
	register(t, r, parent, child)
	registered, err := watch.Next(ctx)
	if err != nil || registered.Commit != reopened.Commit || registered.Tasks[id].Blocked != "" {
		t.Fatalf("registration change: %+v, %v", registered, err)
	}
	replay, err := r.WatchCommits(publication.Seq)
	if err != nil {
		t.Fatal(err)
	}
	next, err := replay.Next(ctx)
	if err != nil || next.Seq != publication.Seq+1 || !slices.Equal(next.Tasks, []durable.TaskID{root}) {
		t.Fatalf("replayed reservation: %+v, %v", next, err)
	}
	if err := r.Cancel(ctx, root, "finished test"); err != nil {
		t.Fatal(err)
	}
	cancelRequested, err := watch.Next(ctx)
	if err != nil || !cancelRequested.Tasks[root].CancelRequested || !cancelRequested.Tasks[id].CancelRequested {
		t.Fatalf("cancellation graph: %+v, %v", cancelRequested, err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	settled, err := watch.Next(ctx)
	if err != nil || len(settled.Tasks) != 0 {
		t.Fatalf("terminal graph: %+v, %v", settled, err)
	}
}

func finishTask(ctx context.Context, task *durable.TaskContext) error {
	return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(nil) })
}

func openRuntime(t *testing.T, path string) *durable.Runtime {
	t.Helper()
	r, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func register(t *testing.T, r *durable.Runtime, definitions ...durable.TaskDefinition) {
	t.Helper()
	for _, def := range definitions {
		if err := r.Register(def); err != nil {
			t.Fatal(err)
		}
	}
}
