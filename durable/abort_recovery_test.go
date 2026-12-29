package durable_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

var cleanupDocument = durable.DocumentDefinition{Key: "abort-cleanup", Version: 1}

const crashExit = 86

func abortRecoveryTask(abort durable.PhaseFunc) durable.TaskDefinition {
	return durable.TaskDefinition{
		Kind: "recover-abort", Version: 1, InitialPhase: "start", Abort: abort,
		Phases: map[string]durable.PhaseFunc{
			"start": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Sleep("start", 42, time.Time{}, "ready")
				})
			},
		},
	}
}

func TestAbortHandlerCrashRecovery(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprintf("limit-%d", limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "abort.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAbortCrashProcess$")
			cmd.Env = append(os.Environ(), "DURA_ABORT_CRASH_DB="+path)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}

			r, err := durable.OpenWithOptions(path, durable.Options{RestartLimit: limit})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			rollback := errors.New("cancel cleanup transaction")
			register(t, r, abortRecoveryTask(func(ctx context.Context, task *durable.TaskContext) error {
				snapshot := task.Task()
				if snapshot.Restarts != 1 || string(snapshot.Checkpoint) != "42" ||
					snapshot.CancelReason != "stop" || !snapshot.Background {
					return fmt.Errorf("abort snapshot: %+v", snapshot)
				}
				if err := task.Commit(ctx, func(tx *durable.Tx) error {
					if err := tx.PutDocument(cleanupDocument, "rolled back"); err != nil {
						return err
					}
					if err := tx.Abort(nil); err != nil {
						return err
					}
					return rollback
				}); !errors.Is(err, rollback) {
					return fmt.Errorf("abort rollback: %w", err)
				}
				return task.Commit(ctx, func(tx *durable.Tx) error {
					progress, err := tx.Document(cleanupDocument)
					if err != nil || string(progress.Value) != "\"before crash\"" {
						return fmt.Errorf("persisted cleanup progress: %+v, %w", progress, err)
					}
					if err := tx.PutDocument(cleanupDocument, "finished"); err != nil {
						return err
					}
					return tx.Abort("compensated")
				})
			}))
			id, err := r.Submit(ctx, durable.Submission{Key: "stable", Kind: "recover-abort", Version: 1, Background: true})
			if err != nil {
				t.Fatal(err)
			}
			record, err := r.GetTask(ctx, id)
			if err != nil || record.Status != durable.Pending || record.Restarts != 1 || !record.CancelRequested {
				t.Fatalf("recovered record: %+v, %v", record, err)
			}
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			receipt, err := r.Wait(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			doc, err := r.Snapshot(ctx, cleanupDocument)
			if err != nil {
				t.Fatal(err)
			}
			if limit == 1 {
				if receipt.Status != durable.Faulted || receipt.Error != "restart_limit" ||
					receipt.Restarts != 1 || string(doc.Value) != "\"before crash\"" {
					t.Fatalf("exhausted abort: %+v, document %q", receipt, doc.Value)
				}
			} else if receipt.Status != durable.Canceled || receipt.Error != "stop" ||
				string(receipt.Result) != "\"compensated\"" || string(doc.Value) != "\"finished\"" || doc.Revision != 2 {
				t.Fatalf("resumed abort: %+v, document %+v", receipt, doc)
			}
		})
	}
}

func TestAbortCrashProcess(t *testing.T) {
	t.Parallel()
	path := os.Getenv("DURA_ABORT_CRASH_DB")
	if path == "" {
		t.Skip("crash subprocess helper")
	}
	ctx := context.Background()
	r := openRuntime(t, path)
	register(t, r, abortRecoveryTask(func(ctx context.Context, task *durable.TaskContext) error {
		if err := task.Commit(ctx, func(tx *durable.Tx) error {
			return tx.PutDocument(cleanupDocument, "before crash")
		}); err != nil {
			return err
		}
		os.Exit(crashExit)
		return nil
	}))
	id, err := r.Submit(ctx, durable.Submission{Key: "stable", Kind: "recover-abort", Version: 1, Background: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Cancel(ctx, id, "stop"); err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	t.Fatal("abort handler did not reach crash")
}

func TestClosingAnAbortHandlerDoesNotChargeRestart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "graceful.sqlite")
	r := openRuntime(t, path)
	defer r.Close()
	started := make(chan struct{})
	register(t, r, abortRecoveryTask(func(ctx context.Context, _ *durable.TaskContext) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}))
	id, err := r.Submit(ctx, durable.Submission{Kind: "recover-abort", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Cancel(ctx, id, "before close"); err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- r.Run(ctx) }()
	select {
	case <-started:
	case err := <-runDone:
		t.Fatalf("scheduler: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	<-runDone

	reopened, err := durable.OpenWithOptions(path, durable.Options{RestartLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	register(t, reopened, abortRecoveryTask(func(ctx context.Context, task *durable.TaskContext) error {
		return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(nil) })
	}))
	before, err := reopened.GetTask(ctx, id)
	if err != nil || before.Status != durable.Pending || before.Restarts != 0 || !before.CancelRequested {
		t.Fatalf("cleanly stopped abort: %+v, %v", before, err)
	}
	if err := reopened.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	task, err := reopened.Wait(ctx, id)
	if err != nil || task.Status != durable.Canceled || task.Error != "before close" {
		t.Fatalf("resumed abort receipt: %+v, %v", task, err)
	}
}
