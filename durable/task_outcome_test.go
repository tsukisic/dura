package durable_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestMissingDefinitionRemainsLiveUntilOrphaned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "orphan.sqlite")
	r := openRuntime(t, path)
	defer r.Close()

	def := abortRecoveryTask(nil)
	register(t, r, def)
	id, err := r.Submit(ctx, durable.Submission{Kind: def.Kind, Version: 1})
	if err != nil {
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
	if err := r.Cancel(ctx, id, "orphan test"); err != nil {
		t.Fatal(err)
	}
	receipt, err := r.Wait(ctx, id)
	if err != nil || receipt.Status != durable.Orphaned || receipt.Error != string(durable.TaskGraphMissingTask) ||
		receipt.CancelReason != "orphan test" {
		t.Fatalf("orphan receipt: %+v, %v", receipt, err)
	}
	after, err := r.TaskGraph(ctx)
	if err != nil || len(after.Tasks) != 0 {
		t.Fatalf("task graph after orphan settlement: %+v, %v", after, err)
	}
}

func TestFaultWaitsForOwnedCleanupBeforeRetirement(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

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
	terminal := make(chan durable.Task, 2)
	parent := durable.TaskDefinition{
		Kind: "fault-parent", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				if err := task.Commit(ctx, func(tx *durable.Tx) error {
					_, err := tx.Child(durable.Submission{Key: "child", Kind: child.Kind, Version: 1})
					return err
				}); err != nil {
					return err
				}
				panic("fault parent")
			},
		},
		OnTerminal: func(tx *durable.Tx, task durable.Task) error {
			tx.AfterCommit(func() { terminal <- task })
			return nil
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
	select {
	case got := <-terminal:
		t.Fatalf("terminal callback before owned cleanup: %+v", got)
	default:
	}
	close(release)
	receipt, err := r.Wait(ctx, id)
	if err != nil || receipt.Status != durable.Faulted || !strings.Contains(receipt.Error, "fault parent") {
		t.Fatalf("fault receipt: %+v, %v", receipt, err)
	}
	select {
	case got := <-terminal:
		if got.ID != id || got.Status != durable.Faulted || got.Error != receipt.Error {
			t.Fatalf("terminal callback task: %+v", got)
		}
	default:
		t.Fatal("missing terminal callback after commit")
	}
	select {
	case got := <-terminal:
		t.Fatalf("duplicate terminal callback: %+v", got)
	default:
	}
}
