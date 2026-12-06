package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestRuntimeBackendConformance(t *testing.T) {
	for _, backend := range []string{"file", "memory"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var r *durable.Runtime
			var err error
			if backend == "memory" {
				r, err = durable.OpenMemory()
			} else {
				r, err = durable.Open(filepath.Join(t.TempDir(), "runtime.sqlite"))
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()

			doc := durable.DocumentDefinition{Key: "counter", Version: 1}
			def := durable.TaskDefinition{
				Kind: "increment", Version: 1, InitialPhase: "start",
				Phases: map[string]durable.PhaseFunc{
					"start": func(ctx context.Context, task *durable.TaskContext) error {
						return task.Commit(ctx, func(tx *durable.Tx) error {
							current, err := tx.GetOrCreateDocument(doc, func() (any, error) { return 0, nil })
							if err != nil {
								return err
							}
							var n int
							if err := json.Unmarshal(current.Value, &n); err != nil {
								return err
							}
							if err := tx.PutDocument(doc, n+1); err != nil {
								return err
							}
							return tx.Complete(n + 1)
						})
					},
				},
			}
			register(t, r, def)
			req := durable.Submission{Kind: def.Kind, Version: def.Version, Background: true}
			rollback := errors.New("rollback")
			if err := r.Transaction(ctx, func(tx *durable.Tx) error {
				if _, err := tx.Submit(req); err != nil {
					return err
				}
				if err := tx.PutDocument(doc, 100); err != nil {
					return err
				}
				return rollback
			}); !errors.Is(err, rollback) {
				t.Fatal(err)
			}
			if seq, err := r.LatestCommit(ctx); err != nil || seq != 0 {
				t.Fatalf("commit after rollback: %d, %v", seq, err)
			}
			if _, err := r.Snapshot(ctx, doc); !errors.Is(err, durable.ErrNotFound) {
				t.Fatalf("document after rollback: %v", err)
			}
			graph, err := r.TaskGraph(ctx)
			if err != nil || len(graph.Tasks) != 0 {
				t.Fatalf("tasks after rollback: %+v, %v", graph, err)
			}
			watch, err := r.WatchDocument(doc, 0)
			if err != nil {
				t.Fatal(err)
			}

			const count = 12
			var clients sync.WaitGroup
			taskErrors := make(chan error, count)
			runDone := make(chan error, 1)
			go func() { runDone <- r.Run(ctx) }()
			for i := range count {
				clients.Go(func() {
					request := req
					request.Key = strconv.Itoa(i)
					id, err := r.Submit(ctx, request)
					if err == nil {
						var receipt durable.Task
						receipt, err = r.Wait(ctx, id)
						if err == nil && receipt.Status != durable.Completed {
							err = fmt.Errorf("task %d did not complete: %+v", id, receipt)
						}
					}
					taskErrors <- err
				})
			}
			clients.Wait()
			for range count {
				if err := <-taskErrors; err != nil {
					t.Fatal(err)
				}
			}
			// The initialization and first increment share one commit, so
			// revision one is the committed increment, not the staged zero.
			for want := 1; want <= count; want++ {
				update, err := watch.Next(ctx)
				if err != nil || update.Revision != int64(want) || string(update.Value) != strconv.Itoa(want) {
					t.Fatalf("increment %d: %q, %v", want, update.Value, err)
				}
			}
			first, err := r.SnapshotAt(ctx, doc, 1)
			if err != nil || string(first.Value) != "1" {
				t.Fatalf("first committed revision: %+v, %v", first, err)
			}
			latest, err := r.Snapshot(ctx, doc)
			if err != nil || latest.Revision != count || string(latest.Value) != strconv.Itoa(count) {
				t.Fatalf("latest committed revision: %+v, %v", latest, err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			<-runDone
			if _, err := r.Snapshot(ctx, doc); !errors.Is(err, durable.ErrClosed) {
				t.Fatalf("closed runtime read: %v", err)
			}
		})
	}
}

func TestMemoryInstancesAreIndependent(t *testing.T) {
	ctx := context.Background()
	a, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	doc := durable.DocumentDefinition{Key: "same-key", Version: 1}
	for i, r := range []*durable.Runtime{a, b} {
		if seq, err := r.LatestCommit(ctx); err != nil || seq != 0 {
			t.Fatalf("instance %d initial commit: %d, %v", i, seq, err)
		}
		if err := r.Transaction(ctx, func(tx *durable.Tx) error {
			return tx.PutDocument(doc, i)
		}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := a.Snapshot(ctx, doc)
	if err != nil || string(got.Value) != "0" {
		t.Fatalf("first instance: %+v, %v", got, err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	got, err = b.Snapshot(ctx, doc)
	if err != nil || string(got.Value) != "1" {
		t.Fatalf("second instance after closing first: %+v, %v", got, err)
	}
}
