package durable_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

func TestMissingDefinitionRemainsLiveUntilOrphaned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "orphan.sqlite")
	r := openRuntime(t, path)
	defer r.Close()

	doc := durable.DocumentDefinition{Key: "temporary", Version: 1}
	def := abortRecoveryTask(nil)
	register(t, r, def)
	var id durable.TaskID
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		id, err = tx.Submit(durable.Submission{Kind: def.Kind, Version: 1})
		if err != nil {
			return err
		}
		return tx.PutTaskDocument(id, doc, true)
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r = openRuntime(t, path)
	defer r.Close()
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	graph, err := r.TaskGraph(ctx)
	if err != nil || graph.Tasks[id].Status != durable.Pending || graph.Tasks[id].Blocked != durable.TaskGraphMissingTask {
		t.Fatalf("blocked task: %+v, %v", graph, err)
	}
	watch, err := r.WatchTaskDocument(ctx, id, doc, 1)
	if err != nil {
		t.Fatal(err)
	}
	commits, err := r.ObserveCommits(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Cancel(ctx, id, "orphan test"); err != nil {
		t.Fatal(err)
	}
	receipt, err := r.Wait(ctx, id)
	if err != nil || receipt.Status != durable.Orphaned || receipt.Error != string(durable.TaskGraphMissingTask) ||
		receipt.CancelReason != "orphan test" {
		t.Fatalf("orphan receipt: %+v, %v", receipt, err)
	}
	publication, err := commits.Next(ctx)
	if err != nil || len(publication.Tasks) != 1 || publication.Tasks[0] != id ||
		len(publication.Documents) != 1 || publication.Documents[0].Kind != durable.DocumentRetired {
		t.Fatalf("orphan publication: %+v, %v", publication, err)
	}
	retired, err := watch.Next(ctx)
	if err != nil || retired.Record.RetiredAt != publication.Seq {
		t.Fatalf("orphan document retirement: %+v, %v", retired, err)
	}
}

func TestFaultWaitsForOwnedCleanupBeforeRetirement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	doc := durable.DocumentDefinition{Key: "temporary", Version: 1}
	childCleanup := make(chan struct{})
	release := make(chan struct{})
	child := durable.TaskDefinition{
		Kind: "fault-child", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{"start": finishTask},
		Abort: func(ctx context.Context, task *durable.TaskContext) error {
			close(childCleanup)
			select {
			case <-release:
				return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(nil) })
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	parent := durable.TaskDefinition{
		Kind: "fault-parent", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				if err := task.Commit(ctx, func(tx *durable.Tx) error {
					_, err := tx.Child(durable.Submission{Key: "child", Kind: child.Kind, Version: 1})
					if err != nil {
						return err
					}
					return tx.PutTaskDocument(task.Task().ID, doc, "before fault")
				}); err != nil {
					return err
				}
				panic("fault parent")
			},
		},
	}
	register(t, r, child, parent)
	id, err := r.Submit(ctx, durable.Submission{Kind: parent.Kind, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- r.Run(ctx) }()
	select {
	case <-childCleanup:
	case err := <-runDone:
		t.Fatalf("scheduler: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	graph, err := r.TaskGraph(ctx)
	if err != nil || graph.Tasks[id].Status != durable.Completing || graph.Tasks[id].Outcome != durable.Faulted {
		t.Fatalf("fault held for cleanup: %+v, %v", graph, err)
	}
	watch, err := r.WatchTaskDocument(ctx, id, doc, 0)
	if err != nil {
		t.Fatal(err)
	}
	before, err := watch.Next(ctx)
	if err != nil || before.Record.RetiredAt != 0 || string(before.Value) != "\"before fault\"" {
		t.Fatalf("held task document: %+v, %v", before, err)
	}
	close(release)
	receipt, err := r.Wait(ctx, id)
	if err != nil || receipt.Status != durable.Faulted || !strings.Contains(receipt.Error, "fault parent") {
		t.Fatalf("fault receipt: %+v, %v", receipt, err)
	}
	retired, err := watch.Next(ctx)
	if err != nil || retired.Record.RetiredAt == 0 {
		t.Fatalf("fault retirement: %+v, %v", retired, err)
	}
	if _, err := watch.Next(ctx); !errors.Is(err, durable.ErrDocumentRetired) {
		t.Fatalf("document after fault retirement: %v", err)
	}
}
