package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

func TestTaskDocumentsRetireWithTerminalOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "owned-documents.sqlite")
	r := openRuntime(t, path)
	state := durable.DocumentDefinition{Key: "state", Version: 1}
	parentDef := durable.TaskDefinition{Kind: "parent", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{"start": func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error {
				if _, err := tx.Child(durable.Submission{Key: "child", Kind: "child", Version: 1}); err != nil {
					return err
				}
				if err := tx.PutTaskDocument(task.Task().ID, state, "completing"); err != nil {
					return err
				}
				return tx.Complete("done")
			})
		}}}
	childDef := durable.TaskDefinition{Kind: "child", Version: 1, InitialPhase: "park",
		Phases: map[string]durable.PhaseFunc{
			"park": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Sleep("finish", nil, time.Time{}, "finish")
				})
			},
			"finish": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					if err := tx.PutTaskDocument(task.Task().ID, state, "same commit"); err != nil {
						return err
					}
					return tx.Complete(nil)
				})
			},
		}}
	register(t, r, parentDef, childDef)
	var owner durable.TaskID
	err := r.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		owner, err = tx.Submit(durable.Submission{Kind: "parent", Version: 1})
		if err != nil {
			return err
		}
		if err := tx.PutDocument(state, "global"); err != nil {
			return err
		}
		return tx.PutTaskDocument(owner, state, "pending")
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	graph, err := r.TaskGraph(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if graph.Tasks[owner].Status != durable.Completing || graph.Tasks[owner].Outcome != durable.Completed {
		t.Fatalf("owner did not hold its completion: %+v", graph)
	}
	var child durable.TaskID
	for id, node := range graph.Tasks {
		if node.Owner == owner {
			child = id
		}
	}
	if child == 0 {
		t.Fatal("missing child")
	}
	doc, err := r.SnapshotTaskDocument(ctx, owner, state)
	if err != nil || doc.Record.Owner != owner || string(doc.Value) != `"completing"` {
		t.Fatalf("completing owner's document: %+v, %v", doc, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	r = openRuntime(t, path)
	register(t, r, parentDef, childDef)
	parentWatch, err := r.WatchTaskDocument(ctx, owner, state, doc.Revision)
	if err != nil {
		t.Fatal(err)
	}
	childWatch, err := r.WatchTaskDocument(ctx, child, state, 0)
	if err != nil {
		t.Fatal(err)
	}
	base, err := r.LatestCommit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Signal(ctx, child, "finish", nil); err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}

	retired, err := parentWatch.Next(ctx)
	if err != nil || retired.Record.ID != doc.Record.ID || retired.Record.RetiredAt <= base || retired.Value != nil {
		t.Fatalf("parent retirement: %+v, %v", retired, err)
	}
	childRetired, err := childWatch.Next(ctx)
	if err != nil || childRetired.Record.CreatedAt != childRetired.Record.RetiredAt || childRetired.Value != nil {
		t.Fatalf("same-commit child retirement: %+v, %v", childRetired, err)
	}
	if _, err := parentWatch.Next(ctx); !errors.Is(err, durable.ErrDocumentRetired) {
		t.Fatalf("completed watch: %v", err)
	}
	if _, err := r.SnapshotTaskDocument(ctx, owner, state); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("owned value after terminal: %v", err)
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error { return tx.PutTaskDocument(owner, state, "late") }); !errors.Is(err, durable.ErrDocumentRetired) {
		t.Fatalf("owned value recreation: %v", err)
	}
	watch, err := r.WatchCommits(retired.Commit - 1)
	if err != nil {
		t.Fatal(err)
	}
	publication, err := watch.Next(ctx)
	if err != nil || publication.Seq != retired.Commit || len(publication.Tasks) != 1 ||
		publication.Tasks[0] != owner || len(publication.Documents) != 1 ||
		publication.Documents[0].Kind != durable.DocumentRetired {
		t.Fatalf("terminal publication: %+v, %v", publication, err)
	}
	if got, err := r.Snapshot(ctx, state); err != nil || string(got.Value) != `"global"` {
		t.Fatalf("global document: %+v, %v", got, err)
	}
}

func TestDocumentForkPoliciesAndLifetimeRollback(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "policies.sqlite")
	r := openRuntime(t, path)
	source := durable.DocumentDefinition{Key: "source", Version: 1}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error { return tx.PutDocument(source, "first") }); err != nil {
		t.Fatal(err)
	}
	first, err := r.Snapshot(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.RetireDocument(source.Key); err != nil {
			return err
		}
		return tx.PutDocument(source, "replacement")
	}); err != nil {
		t.Fatal(err)
	}
	replacement, err := r.Snapshot(ctx, source)
	if err != nil || replacement.Record.ID == first.Record.ID || replacement.Revision != 1 {
		t.Fatalf("replacement: %+v, %v", replacement, err)
	}

	for _, test := range []struct {
		key  string
		opts durable.DocumentForkOptions
		want string
	}{
		{"as-of", durable.DocumentForkOptions{Mode: durable.ForkAsOf, AsOf: first.Commit}, `"first"`},
		{"current", durable.DocumentForkOptions{Mode: durable.ForkCurrent}, `"replacement"`},
	} {
		src, err := r.ForkDocumentWithOptions(ctx, source.Key, test.key, test.opts)
		if err != nil || string(src.Value) != test.want || src.Revision != 1 {
			t.Fatalf("%s fork: %+v, %v", test.key, src, err)
		}
	}
	initial := durable.DocumentDefinition{Key: "initial", Version: 2}
	if got, err := r.ForkDocumentWithOptions(ctx, source.Key, initial.Key, durable.DocumentForkOptions{Mode: durable.ForkInitial}); err != nil || got.Record.ID != 0 {
		t.Fatalf("initial fork: %+v, %v", got, err)
	}
	if _, err := r.Snapshot(ctx, initial); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("initial fork created a document: %v", err)
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.GetOrCreateDocument(initial, func() (any, error) { return "initialized", nil })
		return err
	}); err != nil {
		t.Fatal(err)
	}

	before, err := r.LatestCommit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = r.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.ForkDocumentWithOptions(source.Key, "rolled-back", durable.DocumentForkOptions{Mode: durable.ForkCurrent}); err != nil {
			return err
		}
		return tx.RetireDocument(source.Key)
	})
	if !errors.Is(err, durable.ErrConflict) {
		t.Fatalf("same-transaction retirement and copy: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	r = openRuntime(t, path)
	if after, err := r.LatestCommit(ctx); err != nil || after != before {
		t.Fatalf("rollback sequence: %d, %v", after, err)
	}
	if _, err := r.Snapshot(ctx, durable.DocumentDefinition{Key: "rolled-back", Version: 1}); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("target survived rollback: %v", err)
	}
	history, err := r.SnapshotAsOf(ctx, source, first.Commit)
	if err != nil || history.Record.ID != first.Record.ID || history.Record.RetiredAt != replacement.Commit || string(history.Value) != `"first"` {
		t.Fatalf("historical source: %+v, %v", history, err)
	}
	current, err := r.Snapshot(ctx, source)
	if err != nil || current.Record.ID != replacement.Record.ID || string(current.Value) != `"replacement"` {
		t.Fatalf("current source: %+v, %v", current, err)
	}
	migratedCopy, err := r.Snapshot(ctx, durable.DocumentDefinition{Key: "as-of", Version: 2, Migrate: func(value json.RawMessage, _ int) (any, error) {
		return map[string]json.RawMessage{"result": value}, nil
	}})
	if err != nil || migratedCopy.StoredVersion != 1 || string(migratedCopy.Value) != `{"result":"first"}` {
		t.Fatalf("copied stored version: %+v, %v", migratedCopy, err)
	}
}
