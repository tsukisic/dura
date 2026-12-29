package durable_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestForegroundIdleAndCancellationSkipBackgroundSubtree(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	childStarted := make(chan durable.TaskID, 1)
	child := durable.TaskDefinition{Kind: "child", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				childStarted <- task.Task().ID
				<-ctx.Done()
				return ctx.Err()
			},
		},
	}
	owner := durable.TaskDefinition{Kind: "owner", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					_, err := tx.Child(durable.Submission{Key: "child", Kind: child.Kind, Version: 1})
					if err != nil {
						return err
					}
					return tx.Complete("held")
				})
			},
		},
	}
	foregroundStarted := make(chan struct{})
	foreground := durable.TaskDefinition{Kind: "foreground", Version: 1, InitialPhase: "start",
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				close(foregroundStarted)
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Sleep("start", nil, time.Time{}, "wake")
				})
			},
		},
	}
	register(t, r, owner, child, foreground)
	backgroundID, err := r.Submit(ctx, durable.Submission{Key: "owner", Kind: owner.Kind, Version: 1, Background: true})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- r.Run(ctx) }()
	var childID durable.TaskID
	select {
	case childID = <-childStarted:
	case err := <-runDone:
		t.Fatalf("scheduler: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := r.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}

	foregroundID, err := r.Submit(ctx, durable.Submission{Kind: foreground.Kind, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-foregroundStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelWait()
	if err := r.WaitForIdle(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("foreground idle with a live task: %v", err)
	}
	if err := r.CancelAll(ctx, "foreground only", false); err != nil {
		t.Fatal(err)
	}
	if err := r.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	receipt, err := r.Wait(ctx, foregroundID)
	if err != nil || receipt.Status != durable.Canceled || receipt.CancelReason != "foreground only" {
		t.Fatalf("foreground receipt: %+v, %v", receipt, err)
	}

	childTask, err := r.GetTask(ctx, childID)
	if err != nil || childTask.Status != durable.Running || childTask.CancelRequested {
		t.Fatalf("background descendant: %+v, %v", childTask, err)
	}
	waitCtx, cancelBackgroundWait := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelBackgroundWait()
	if _, err := r.Wait(waitCtx, backgroundID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("explicit wait for background receipt: %v", err)
	}

	if err := r.CancelAll(ctx, "including background", true); err != nil {
		t.Fatal(err)
	}
	receipt, err = r.Wait(ctx, backgroundID)
	if err != nil || receipt.Status != durable.Completed || receipt.CancelReason != "including background" {
		t.Fatalf("held outcome after cancellation: %+v, %v", receipt, err)
	}
	receipt, err = r.Wait(ctx, childID)
	if err != nil || receipt.Status != durable.Canceled || receipt.CancelReason != "including background" {
		t.Fatalf("background descendant receipt: %+v, %v", receipt, err)
	}
}
