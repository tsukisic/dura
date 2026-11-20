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

	"github.com/tsukisic/gopi/durable"
)

var progressDocument = durable.DocumentDefinition{
	Key: "test.progress", Version: 1, History: durable.HistoryLatest, Fork: durable.ForkInitial,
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
			commits, err := r.ObserveCommits(ctx)
			if err != nil {
				t.Fatal(err)
			}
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
			stored, err := r.SnapshotAsOf(ctx, progressDocument, base.Commit)
			if err != nil || string(stored.Value) != `"initial"` || stored.Deferred {
				t.Fatalf("stored baseline %+v (%s), %v", stored, stored.Value, err)
			}
			if latest, err := r.LatestCommit(ctx); err != nil || latest != base.Commit {
				t.Fatalf("latest = %v, %v, want %v", latest, err, base.Commit)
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
			publication, err := commits.Next(ctx)
			if err != nil || publication.Seq != base.Commit+1 || len(publication.Documents) != 2 {
				t.Fatalf("dependency publication %+v, %v", publication, err)
			}
			source := requireCommitDocument(t, r, progressDocument, `"complete"`, 2, false)
			result := requireCommitDocument(t, r, derived, `"complete"`, 1, false)
			if source.Commit != publication.Seq || result.Commit != publication.Seq {
				t.Fatalf("dependency and result: commits %d and %d, published %d", source.Commit, result.Commit, publication.Seq)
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
			commits, err := r.ObserveCommits(ctx)
			if err != nil {
				t.Fatal(err)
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
			publication, err := commits.Next(ctx)
			if err != nil || len(publication.Documents) != 2 {
				t.Fatalf("deadline publication %+v, %v", publication, err)
			}
			requireCommitDocument(t, r, progressDocument, `"updated"`, 2, false)
			requireCommitDocument(t, r, second, `"second"`, 2, false)
		})
	}
}

func TestDeferredSQLitePersistenceBoundaries(t *testing.T) {
	for _, mode := range []string{"held", "flush", "close", "dependent"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			file := filepath.Join(t.TempDir(), "deferred.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDeferredSQLiteProcess$")
			cmd.Env = append(os.Environ(), "GOPI_DEFERRED_CRASH_FILE="+file, "GOPI_DEFERRED_CRASH_MODE="+mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}
			r, err := durable.Open(file)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if mode == "held" {
				requireCommitDocument(t, r, progressDocument, `"initial"`, 1, false)
				return
			}
			doc := requireCommitDocument(t, r, progressDocument, `"live"`, 2, false)
			if mode == "dependent" {
				result := requireCommitDocument(t, r, durable.DocumentDefinition{Key: "derived", Version: 1}, `"live"`, 1, false)
				if result.Commit != doc.Commit {
					t.Fatalf("dependency stored at %d, derived at %d", doc.Commit, result.Commit)
				}
			}
		})
	}
}

func TestDeferredSQLiteProcess(t *testing.T) {
	file := os.Getenv("GOPI_DEFERRED_CRASH_FILE")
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
	switch os.Getenv("GOPI_DEFERRED_CRASH_MODE") {
	case "flush":
		err = r.FlushDeferred(t.Context())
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

func TestDeferredRetirementAndVersionChange(t *testing.T) {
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
			doc = requireCommitDocument(t, r, v2, `"version-two"`, 3, false)
			putCommitDocument(t, r, v2, "held-before-retirement", opts)
			watch, err := r.WatchDocument(v2, doc.Revision)
			if err != nil {
				t.Fatal(err)
			}
			commits, err := r.ObserveCommits(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.TransactionWithOptions(ctx, opts, func(tx *durable.Tx) error {
				return tx.RetireDocument(v2.Key)
			}); err != nil {
				t.Fatal(err)
			}
			ev, err := commits.Next(ctx)
			if err != nil || len(ev.Documents) != 1 || ev.Documents[0].Kind != durable.DocumentRetired {
				t.Fatalf("retirement publication %+v, %v", ev, err)
			}
			retired, err := watch.Next(ctx)
			if err != nil || retired.Record.RetiredAt != ev.Seq || retired.Value != nil {
				t.Fatalf("retired watch %+v, %v", retired, err)
			}
			version, err := r.SnapshotAt(ctx, v2, doc.Revision+1)
			if err != nil || string(version.Value) != `"held-before-retirement"` {
				t.Fatalf("final historical version %+v (%s), %v", version, version.Value, err)
			}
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
						return fmt.Errorf("phase progress %+v: %v", doc, err)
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
