package durable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestCancelOwnedTreeDrainsActivePhase(t *testing.T) {
	t.Parallel()
	r, err := durable.Open(filepath.Join(t.TempDir(), "cancel.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan durable.TaskID, 1)
	grandchildren := make(chan durable.TaskID, 1)
	interrupted := make(chan error, 1)
	abortOrder := make(chan string, 3)
	release := make(chan struct{})
	defer func() {
		close(release)
		r.Close()
	}()

	def := func(kind, initial string, phases map[string]durable.PhaseFunc) {
		t.Helper()
		if err := r.Register(durable.TaskDefinition{
			Kind: kind, Version: 1, InitialPhase: initial, Phases: phases,
			Abort: func(ctx context.Context, task *durable.TaskContext) error {
				if task.Task().CancelReason != "request withdrawn" {
					return fmt.Errorf("unexpected cancel reason: %q", task.Task().CancelReason)
				}
				abortOrder <- kind
				return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(kind) })
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	sub := func(kind string) durable.Submission {
		return durable.Submission{Kind: kind, Version: 1, Key: kind}
	}
	unexpected := func(context.Context, *durable.TaskContext) error {
		return errors.New("canceled task was resumed")
	}
	def("parent", "spawn", map[string]durable.PhaseFunc{
		"spawn": func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error {
				id, err := tx.Child(sub("child"))
				if err != nil {
					return err
				}
				return tx.Wait("resume", nil, id)
			})
		},
		"resume": unexpected,
	})
	def("child", "spawn", map[string]durable.PhaseFunc{
		"spawn": func(ctx context.Context, task *durable.TaskContext) error {
			var id durable.TaskID
			err := task.Commit(ctx, func(tx *durable.Tx) error {
				var err error
				id, err = tx.Child(sub("grandchild"))
				if err != nil {
					return err
				}
				return tx.Checkpoint("active", nil)
			})
			if err == nil {
				grandchildren <- id
			}
			return err
		},
		"active": func(ctx context.Context, task *durable.TaskContext) error {
			entered <- task.Task().ID
			<-ctx.Done()
			interrupted <- context.Cause(ctx)
			select {
			case <-release:
			case <-time.After(3 * time.Second):
			}
			err := task.Commit(context.WithoutCancel(ctx), func(tx *durable.Tx) error {
				return tx.Complete("late completion")
			})
			if !errors.Is(err, durable.ErrTaskCanceled) {
				interrupted <- fmt.Errorf("late commit: %w", err)
			}
			return err
		},
	})
	def("grandchild", "sleep", map[string]durable.PhaseFunc{
		"sleep": func(ctx context.Context, task *durable.TaskContext) error {
			return task.Commit(ctx, func(tx *durable.Tx) error {
				return tx.Sleep("resume", nil, time.Time{}, "ready")
			})
		},
		"resume": unexpected,
	})
	parent, err := r.Submit(ctx, sub("parent"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var child durable.TaskID
	select {
	case child = <-entered:
	case err := <-done:
		t.Fatalf("scheduler stopped: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	grandchild := <-grandchildren
	const reason = "request withdrawn"
	if err := r.Cancel(ctx, parent, reason); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-interrupted:
		if !errors.Is(err, durable.ErrTaskCanceled) {
			t.Fatalf("phase cause: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	active, err := r.GetTask(ctx, child)
	if err != nil || active.Status != durable.Running || !active.CancelRequested {
		t.Fatalf("active child: %+v, %v", active, err)
	}
	if err := r.Cancel(ctx, parent, "second reason"); err != nil {
		t.Fatal(err)
	}
	if status, err := r.Signal(ctx, grandchild, "ready", 1); status != durable.SignalClosed || err != nil {
		t.Fatalf("signal after cancellation: %s, %v", status, err)
	}
	release <- struct{}{}
	for _, id := range []durable.TaskID{parent, child, grandchild} {
		task, err := r.Wait(ctx, id)
		if err != nil || task.Status != durable.Canceled || task.Error != reason {
			t.Fatalf("settled task %d: %+v, %v", id, task, err)
		}
	}
	for _, want := range []string{"grandchild", "child", "parent"} {
		select {
		case got := <-abortOrder:
			if got != want {
				t.Fatalf("abort order: got %q, want %q", got, want)
			}
		default:
			t.Fatalf("missing abort invocation %q", want)
		}
	}
	select {
	case err := <-interrupted:
		t.Fatal(err)
	default:
	}
}

func TestSQLiteOwnerExcludesConcurrentOpen(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "owner.sqlite")
	type opened struct {
		r   *durable.Runtime
		err error
	}
	open := make(chan opened, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			r, err := durable.Open(path)
			open <- opened{r, err}
		}()
	}
	close(start)
	var owner *durable.Runtime
	var failures []error
	for range 2 {
		out := <-open
		if out.err != nil {
			failures = append(failures, out.err)
			continue
		}
		if owner != nil {
			out.r.Close()
			owner.Close()
			t.Fatal("two runtimes owned the same SQLite database")
		}
		owner = out.r
	}
	if owner == nil {
		t.Fatalf("no runtime acquired ownership: %v", failures)
	}
	if err := owner.Transaction(context.Background(), func(tx *durable.Tx) error {
		return tx.PutDocument(durable.DocumentDefinition{Key: "owner", Version: 1}, "committed")
	}); err != nil {
		owner.Close()
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	doc, err := reopened.Snapshot(context.Background(), durable.DocumentDefinition{Key: "owner", Version: 1})
	if err != nil || string(doc.Value) != `"committed"` {
		t.Fatalf("reopened owner document: %+v, %v", doc, err)
	}
}
