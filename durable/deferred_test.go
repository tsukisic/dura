package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

var progressDocument = durable.DocumentDefinition{
	Key: "test.progress", Version: 1, History: durable.HistoryLatest,
}

func openCommitBackend(t *testing.T, backend string, opts durable.Options) *durable.Runtime {
	t.Helper()
	var r *durable.Runtime
	var err error
	if backend == "memory" {
		r, err = durable.OpenMemoryWithOptions(opts)
	} else {
		r, err = durable.OpenWithOptions(filepath.Join(t.TempDir(), "commits.sqlite"), opts)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func putCommitDocument(t *testing.T, r *durable.Runtime, def durable.DocumentDefinition, value string, opts durable.CommitOptions) {
	t.Helper()
	if err := r.TransactionWithOptions(t.Context(), opts, func(tx *durable.Tx) error {
		return tx.PutDocument(def, value)
	}); err != nil {
		t.Fatal(err)
	}
}

func requireCommitDocument(t *testing.T, r *durable.Runtime, def durable.DocumentDefinition, value string, revision int64, deferred bool) durable.Document {
	t.Helper()
	doc, err := r.Snapshot(t.Context(), def)
	if err != nil || string(doc.Value) != value || doc.Revision != revision || doc.Deferred != deferred {
		t.Fatalf("snapshot %+v (%s), err %v, want %s at %d, deferred %t", doc, doc.Value, err, value, revision, deferred)
	}
	return doc
}

func TestDeferredVisibilityAndDurableDependency(t *testing.T) {
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			r := openCommitBackend(t, backend, durable.Options{PersistWithin: durable.DeferUntilFlush})
			opts := durable.CommitOptions{Persistence: durable.PersistDeferred}
			derived := durable.DocumentDefinition{Key: "derived", Version: 1}

			// A permitted creation is immediately durable.
			putCommitDocument(t, r, progressDocument, "initial", opts)
			base := requireCommitDocument(t, r, progressDocument, `"initial"`, 1, false)
			watch, err := r.WatchDocument(progressDocument, base.Revision)
			if err != nil {
				t.Fatal(err)
			}

			for _, value := range []string{"partial", "complete"} {
				putCommitDocument(t, r, progressDocument, value, opts)
				doc, err := watch.Next(ctx)
				if err != nil || !doc.Deferred || doc.Revision != base.Revision || doc.Commit != base.Commit || string(doc.Value) != `"`+value+`"` {
					t.Fatalf("live watch %+v (%s), %v", doc, doc.Value, err)
				}
			}
			live := requireCommitDocument(t, r, progressDocument, `"complete"`, 1, true)
			live.Value[1] = 'X'
			requireCommitDocument(t, r, progressDocument, `"complete"`, 1, true)
			if graph, err := r.TaskGraph(ctx); err != nil || graph.Commit != base.Commit {
				t.Fatalf("latest commit while held = %v, %v, want %v", graph.Commit, err, base.Commit)
			}

			reject := errors.New("reject callback")
			err = r.Transaction(ctx, func(tx *durable.Tx) error {
				if err := tx.PutDocument(progressDocument, "discarded"); err != nil {
					return err
				}
				return reject
			})
			if !errors.Is(err, reject) {
				t.Fatal(err)
			}
			err = r.Transaction(ctx, func(tx *durable.Tx) error {
				doc, err := tx.Document(progressDocument)
				if err == nil && string(doc.Value) != `"complete"` {
					t.Errorf("transaction read %s", doc.Value)
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			requireCommitDocument(t, r, progressDocument, `"complete"`, 1, true)

			err = r.Transaction(ctx, func(tx *durable.Tx) error {
				doc, err := tx.Document(progressDocument)
				if err != nil {
					return err
				}
				return tx.PutDocument(derived, doc.Value)
			})
			if err != nil {
				t.Fatal(err)
			}
			source := requireCommitDocument(t, r, progressDocument, `"complete"`, 2, false)
			result := requireCommitDocument(t, r, derived, `"complete"`, 1, false)
			if source.Commit != base.Commit+1 || result.Commit != source.Commit {
				t.Fatalf("dependency and result: commits %d and %d, want %d", source.Commit, result.Commit, base.Commit+1)
			}

			putCommitDocument(t, r, progressDocument, "third", opts)
			next, err := watch.Next(ctx)
			if err != nil || !next.Deferred || string(next.Value) != `"third"` {
				t.Fatalf("watch after flush %+v (%s), %v", next, next.Value, err)
			}
			register(t, r, timedTask())
			if err := r.TransactionWithOptions(ctx, opts, func(tx *durable.Tx) error {
				if err := tx.PutDocument(progressDocument, "final"); err != nil {
					return err
				}
				_, err := tx.Submit(durable.Submission{Key: "receipt", Kind: "timed", Version: 1})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			requireCommitDocument(t, r, progressDocument, `"final"`, 3, false)
		})
	}
}

func TestDeferredDeadlineFlushesAllHeldDocuments(t *testing.T) {
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			clock := newVirtualClock()
			settings := clock.options()
			settings.PersistWithin = durable.DeferUntilFlush
			r := openCommitBackend(t, backend, settings)
			second := progressDocument
			second.Key += ".second"
			for _, def := range []durable.DocumentDefinition{progressDocument, second} {
				putCommitDocument(t, r, def, "initial", durable.CommitOptions{})
			}
			now := r.Now()
			within := time.Second
			putCommitDocument(t, r, progressDocument, "first", durable.CommitOptions{Persistence: durable.PersistDeferred, Within: &within})
			timer := clock.nextTimer(t, ctx, now.Add(within))
			later := time.Hour
			putCommitDocument(t, r, progressDocument, "updated", durable.CommitOptions{Persistence: durable.PersistDeferred, Within: &later})
			putCommitDocument(t, r, second, "second", durable.CommitOptions{Persistence: durable.PersistDeferred})
			clock.advance(now.Add(within))
			timer.wake()
			waitFlushed := func(def durable.DocumentDefinition) durable.Document {
				t.Helper()
				for {
					doc, err := r.Snapshot(ctx, def)
					if err != nil {
						t.Fatal(err)
					}
					if !doc.Deferred {
						return doc
					}
					select {
					case <-ctx.Done():
						t.Fatalf("timed out waiting for deferred flush of %s: %+v", def.Key, doc)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			d1 := waitFlushed(progressDocument)
			d2 := waitFlushed(second)
			if d1.Commit != d2.Commit {
				t.Fatalf("deadline flushed documents in separate commits: %d vs %d", d1.Commit, d2.Commit)
			}
			requireCommitDocument(t, r, progressDocument, `"updated"`, 2, false)
			requireCommitDocument(t, r, second, `"second"`, 2, false)
		})
	}
}

func TestDeferredSQLitePersistenceBoundaries(t *testing.T) {
	for _, mode := range []string{"held", "close", "dependent"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			file := filepath.Join(t.TempDir(), "deferred.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDeferredSQLiteProcess$")
			cmd.Env = append(os.Environ(), "DURA_DEFERRED_CRASH_FILE="+file, "DURA_DEFERRED_CRASH_MODE="+mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}
			// Verify persisted state via an independent read-only reader first.
			var roDoc durable.Document
			if err := durable.ReadSnapshot(ctx, file, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
				var err error
				roDoc, err = document(progressDocument)
				return err
			}); err != nil {
				t.Fatalf("ReadSnapshot: %v", err)
			}
			if mode == "held" {
				if string(roDoc.Value) != `"initial"` || roDoc.Revision != 1 {
					t.Fatalf("held ReadSnapshot = %+v (%s)", roDoc, roDoc.Value)
				}
				return
			}
			if string(roDoc.Value) != `"live"` || roDoc.Revision != 2 || roDoc.Deferred {
				t.Fatalf("%s ReadSnapshot = %+v (%s)", mode, roDoc, roDoc.Value)
			}
			if mode == "dependent" {
				var roDerived durable.Document
				if err := durable.ReadSnapshot(ctx, file, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
					var err error
					roDerived, err = document(durable.DocumentDefinition{Key: "derived", Version: 1})
					return err
				}); err != nil || string(roDerived.Value) != `"live"` || roDerived.Commit != roDoc.Commit {
					t.Fatalf("dependency ReadSnapshot: %+v (%s), %v (source commit %d)", roDerived, roDerived.Value, err, roDoc.Commit)
				}
			}
		})
	}
}

func TestDeferredSQLiteProcess(t *testing.T) {
	file := os.Getenv("DURA_DEFERRED_CRASH_FILE")
	if file == "" {
		t.Skip("crash subprocess helper")
	}
	r, err := durable.OpenWithOptions(file, durable.Options{PersistWithin: durable.DeferUntilFlush})
	if err != nil {
		t.Fatal(err)
	}
	putCommitDocument(t, r, progressDocument, "initial", durable.CommitOptions{})
	putCommitDocument(t, r, progressDocument, "live", durable.CommitOptions{Persistence: durable.PersistDeferred})
	requireCommitDocument(t, r, progressDocument, `"live"`, 1, true)
	switch os.Getenv("DURA_DEFERRED_CRASH_MODE") {
	case "close":
		err = r.Close()
	case "dependent":
		err = r.Transaction(t.Context(), func(tx *durable.Tx) error {
			doc, err := tx.Document(progressDocument)
			if err != nil {
				return err
			}
			return tx.PutDocument(durable.DocumentDefinition{Key: "derived", Version: 1}, doc.Value)
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	os.Exit(crashExit)
}

func TestDeferredVersionChangeFlushesHeldDocument(t *testing.T) {
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			r := openCommitBackend(t, backend, durable.Options{PersistWithin: durable.DeferUntilFlush})
			opts := durable.CommitOptions{Persistence: durable.PersistDeferred}
			putCommitDocument(t, r, progressDocument, "initial", opts)
			putCommitDocument(t, r, progressDocument, "live", opts)

			v2 := progressDocument
			v2.Version = 2
			v2.Migrate = func(value json.RawMessage, from int) (any, error) {
				if from != 1 || string(value) != `"live"` {
					return nil, fmt.Errorf("migration saw %s at v%d", value, from)
				}
				return "migrated", nil
			}
			doc, err := r.Snapshot(ctx, v2)
			if err != nil || doc.Deferred || doc.Version != 2 || doc.StoredVersion != 1 || string(doc.Value) != `"migrated"` {
				t.Fatalf("version read saw %+v (%s), %v", doc, doc.Value, err)
			}
			requireCommitDocument(t, r, progressDocument, `"live"`, 2, false)
			putCommitDocument(t, r, v2, "version-two", opts)
			requireCommitDocument(t, r, v2, `"version-two"`, 3, false)
		})
	}
}

func TestPhaseCanDeferProgressButPersistsTransition(t *testing.T) {
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			r := openCommitBackend(t, backend, durable.Options{PersistWithin: durable.DeferUntilFlush})
			putCommitDocument(t, r, progressDocument, "initial", durable.CommitOptions{})
			opts := durable.CommitOptions{Persistence: durable.PersistDeferred}
			const kind = "deferred-phase"
			register(t, r, durable.TaskDefinition{
				Kind: kind, Version: 1, InitialPhase: "run",
				Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
					if err := task.CommitWithOptions(ctx, opts, func(tx *durable.Tx) error {
						return tx.PutDocument(progressDocument, "running")
					}); err != nil {
						return err
					}
					doc, err := r.Snapshot(ctx, progressDocument)
					if err != nil || !doc.Deferred {
						return fmt.Errorf("phase progress %+v: %w", doc, err)
					}
					return task.CommitWithOptions(ctx, opts, func(tx *durable.Tx) error {
						progress, err := tx.Document(progressDocument)
						if err != nil {
							return err
						}
						return tx.Complete(progress.Value)
					})
				}},
			})
			id, err := r.Submit(ctx, durable.Submission{Key: "phase", Kind: kind, Version: 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			task, err := r.Wait(ctx, id)
			if err != nil || task.Status != durable.Completed || string(task.Result) != `"running"` {
				t.Fatalf("terminal task %+v, %v", task, err)
			}
			requireCommitDocument(t, r, progressDocument, `"running"`, 2, false)
		})
	}
}
