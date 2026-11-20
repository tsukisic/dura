package durable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

func TestRuntimeCancelKeepsSuccessfulToolReceipt(t *testing.T) {
	for _, replay := range []durable.ReplayPolicy{durable.ReplaySafe, durable.ReplayUnsafe} {
		t.Run(string(replay), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			rt, err := durable.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()

			started := make(chan struct{})
			var calls atomic.Int32
			var continued atomic.Bool
			execute := func(ctx context.Context, _ durable.ToolIntent) (any, error) {
				if calls.Add(1) == 1 {
					close(started)
					<-ctx.Done()
				}
				return "effect completed", nil
			}
			call := durable.ToolCall{Key: "write", Name: "write", Replay: replay}
			register(t, rt, durable.TaskDefinition{
				Kind: "tool", Version: 1, InitialPhase: "run",
				Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
					if _, err := task.Tool(ctx, call, execute); err != nil {
						return err
					}
					continued.Store(true)
					return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete("continued") })
				}},
				Abort: func(ctx context.Context, task *durable.TaskContext) error {
					outcome, err := task.Tool(ctx, call, execute)
					if err != nil {
						return err
					}
					if outcome.Status != durable.ToolCompleted {
						return fmt.Errorf("tool outcome %s: %s", outcome.Status, outcome.Error)
					}
					return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(outcome.Result) })
				},
			})
			id, err := rt.Submit(ctx, durable.Submission{Kind: "tool", Version: 1})
			if err != nil {
				t.Fatal(err)
			}
			runDone := make(chan error, 1)
			go func() { runDone <- rt.RunUntilIdle(ctx) }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := rt.Cancel(ctx, id, "stop"); err != nil {
				t.Fatal(err)
			}
			if err := <-runDone; err != nil {
				t.Fatal(err)
			}
			task, err := rt.Wait(ctx, id)
			if err != nil || task.Status != durable.Canceled || task.Error != "stop" ||
				string(task.Result) != `"effect completed"` || calls.Load() != 1 || continued.Load() {
				t.Fatalf("task = %+v, %v, effects = %d, continued = %t", task, err, calls.Load(), continued.Load())
			}
		})
	}
}

func TestCloseFencesSuccessfulToolSettlement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state.sqlite")
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	started := make(chan *durable.TaskContext, 1)
	returned := make(chan error, 1)
	call := durable.ToolCall{Key: "write", Name: "write", Replay: durable.ReplayUnsafe}
	def := durable.TaskDefinition{
		Kind: "tool", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			_, err := task.Tool(ctx, call, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
				started <- task
				<-ctx.Done()
				return "late result", nil
			})
			returned <- err
			return err
		}},
	}
	register(t, rt, def)
	id, err := rt.Submit(ctx, durable.Submission{Kind: def.Kind, Version: def.Version})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- rt.RunUntilIdle(ctx) }()
	var oldPhase *durable.TaskContext
	select {
	case oldPhase = <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	<-runDone
	if err := <-returned; !errors.Is(err, durable.ErrClosed) && !errors.Is(err, context.Canceled) {
		t.Fatalf("settlement after close = %v", err)
	}
	execute := func(context.Context, durable.ToolIntent) (any, error) {
		t.Error("unsafe tool executed again")
		return nil, nil
	}
	if _, err := oldPhase.Tool(ctx, call, execute); !errors.Is(err, durable.ErrPhaseEnded) {
		t.Fatalf("tool in ended phase = %v", err)
	}
	reopened, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	def.Phases["run"] = func(ctx context.Context, task *durable.TaskContext) error {
		outcome, err := task.Tool(ctx, call, execute)
		if err != nil {
			return err
		}
		return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(outcome.Status) })
	}
	register(t, reopened, def)
	if err := reopened.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	task, err := reopened.Wait(ctx, id)
	if err != nil || task.Status != durable.Completed || string(task.Result) != `"interrupted"` {
		t.Fatalf("reopened receipt = %+v, %v", task, err)
	}
}
