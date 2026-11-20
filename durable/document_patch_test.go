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

func TestDocumentPatchConcurrentEditors(t *testing.T) {
	backends := map[string]func(*testing.T) *durable.Runtime{
		"memory": func(t *testing.T) *durable.Runtime {
			r, err := durable.OpenMemory()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { r.Close() })
			return r
		},
		"sqlite": func(t *testing.T) *durable.Runtime {
			return openRuntime(t, filepath.Join(t.TempDir(), "drafts.sqlite"))
		},
	}
	for name, open := range backends {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r := open(t)
			def := durable.DocumentDefinition{Key: "note", Version: 1}
			base := initPatchDocument(t, ctx, r, def, `{"text":"😀abc","items":["one","two"],"meta":{"a/b~c":false}}`)
			watcher, err := r.WatchDocument(def, base.Revision)
			if err != nil {
				t.Fatal(err)
			}
			left := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
				if err := d.TrimText(durable.DocumentPath{"text"}, 2); err != nil {
					return err
				}
				return d.AppendText(durable.DocumentPath{"text"}, "!")
			})
			right := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
				if err := d.Splice(durable.DocumentPath{"items"}, 1, 1, "new", "extra"); err != nil {
					return err
				}
				return d.Permute(durable.DocumentPath{"items"}, 2, 0, 1)
			})
			results := make(chan error, 2)
			for _, patch := range []durable.DocumentPatch{left, right} {
				go func() {
					_, err := r.ApplyDocumentPatch(ctx, patch)
					results <- err
				}()
			}
			for range 2 {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			for revision := int64(2); revision <= 3; revision++ {
				got, err := watcher.Next(ctx)
				if err != nil || got.Revision != revision {
					t.Fatalf("watch revision %d: %+v, %v", revision, got, err)
				}
				if revision == 3 && string(got.Value) != `{"items":["extra","one","new"],"meta":{"a/b~c":false},"text":"abc!"}` {
					t.Fatalf("merged document: %s", got.Value)
				}
			}
			_, err = r.ApplyDocumentPatch(ctx, left)
			conflict := requirePatchConflict(t, err, durable.PatchOverlappingWrite)
			if conflict.Operation != 1 || conflict.Path != "/text" || conflict.CurrentRevision != 3 {
				t.Fatalf("text conflict: %+v", conflict)
			}

			child := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
				return d.Set(durable.DocumentPath{"meta", "a/b~c"}, true)
			})
			parent := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
				// This explicit assignment has the same value as the baseline.
				return d.Set(durable.DocumentPath{"meta"}, map[string]bool{"a/b~c": false})
			})
			assertPatchValue(t, ctx, r, parent, `{"items":["extra","one","new"],"meta":{"a/b~c":false},"text":"abc!"}`)
			_, err = r.ApplyDocumentPatch(ctx, child)
			conflict = requirePatchConflict(t, err, durable.PatchOverlappingWrite)
			if conflict.Path != "/meta" || conflict.EditPath != "/meta/a~1b~0c" || conflict.ChangedPath != "/meta" || conflict.ChangedRevision != 4 {
				t.Fatalf("ancestor conflict: %+v", conflict)
			}

			tampered := base
			tampered.Value = json.RawMessage(`{"text":"different"}`)
			_, err = r.ApplyDocumentPatch(ctx, preparePatch(t, def, tampered, func(d *durable.DocumentDraft) error {
				return d.AppendText(durable.DocumentPath{"text"}, "!")
			}))
			requirePatchConflict(t, err, durable.PatchBaselineMismatch)

			if err := r.Transaction(ctx, func(tx *durable.Tx) error { return tx.RetireDocument(def.Key) }); err != nil {
				t.Fatal(err)
			}
			_, err = r.ApplyDocumentPatch(ctx, child)
			conflict = requirePatchConflict(t, err, durable.PatchDocumentRetired)
			if !errors.Is(err, durable.ErrDocumentRetired) || conflict.Base.RetiredAt == 0 {
				t.Fatalf("retired conflict: %+v", conflict)
			}
			rebuilt := initPatchDocument(t, ctx, r, def, string(base.Value))
			_, err = r.ApplyDocumentPatch(ctx, child)
			conflict = requirePatchConflict(t, err, durable.PatchDocumentRebuilt)
			if conflict.Base.ID != base.Record.ID || conflict.Current.ID != rebuilt.Record.ID || rebuilt.Revision != base.Revision {
				t.Fatalf("rebuild conflict: %+v", conflict)
			}
		})
	}
}

func TestDocumentPatchArrayRangesAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "ranges.sqlite")
	r := openRuntime(t, path)
	def := durable.DocumentDefinition{Key: "list", Version: 1}
	base := initPatchDocument(t, ctx, r, def, `[1,2,3]`)
	appendItem := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Splice(nil, 99, 99, 4)
	})
	replaceTail := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Splice(nil, 1, 99, 20, 30)
	})
	shift := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Delete(durable.DocumentPath{2})
	})
	head := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Set(durable.DocumentPath{0}, 10)
	})
	assertPatchValue(t, ctx, r, appendItem, `[1,2,3,4]`)
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r = openRuntime(t, path)
	watch, err := r.WatchDocument(def, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if resumed, err := watch.Next(ctx); err != nil || resumed.Revision != 2 || string(resumed.Value) != "[1,2,3,4]" {
		t.Fatalf("reopened watcher: %+v, %v", resumed, err)
	}
	assertPatchValue(t, ctx, r, replaceTail, `[1,20,30,4]`)
	assertPatchValue(t, ctx, r, head, `[10,20,30,4]`)
	_, err = r.ApplyDocumentPatch(ctx, shift)
	conflict := requirePatchConflict(t, err, durable.PatchOverlappingWrite)
	if conflict.Path != "/3" || conflict.ChangedRevision != 2 {
		t.Fatalf("array conflict: %+v", conflict)
	}
}

func TestDocumentPatchTaskCommitAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	def := durable.DocumentDefinition{Key: "state", Version: 1}
	base := initPatchDocument(t, ctx, r, def, `{"status":"pending"}`)
	patch := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Set(durable.DocumentPath{"status"}, "done")
	})
	rollback := errors.New("test rollback")
	var rolledBackAt durable.CommitSeq
	var applied durable.Document
	const kind = "patch-task"
	register(t, r, durable.TaskDefinition{
		Kind: kind, Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			err := task.Commit(ctx, func(tx *durable.Tx) error {
				doc, err := tx.ApplyDocumentPatch(patch)
				if err != nil {
					return err
				}
				rolledBackAt = doc.Commit
				if err := tx.Complete("rolled back"); err != nil {
					return err
				}
				return rollback
			})
			if !errors.Is(err, rollback) {
				return errors.Join(err, errors.New("expected rollback"))
			}
			doc, err := r.Snapshot(ctx, def)
			if err != nil || doc.Revision != base.Revision {
				return errors.Join(err, errors.New("rollback published a revision"))
			}
			state, err := r.GetTask(ctx, task.Task().ID)
			if err != nil || state.Status != durable.Running {
				return errors.Join(err, errors.New("rollback published a transition"))
			}
			return task.Commit(ctx, func(tx *durable.Tx) error {
				applied, err = tx.ApplyDocumentPatch(patch)
				if err != nil {
					return err
				}
				return tx.Complete("committed")
			})
		}},
	})
	id, err := r.Submit(ctx, durable.Submission{Kind: kind, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	watcher, err := r.WatchDocument(def, base.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	task, err := r.GetTask(ctx, id)
	if err != nil || task.Status != durable.Completed || string(task.Result) != `"committed"` {
		t.Fatalf("task: %+v, %v", task, err)
	}
	doc, err := watcher.Next(ctx)
	if err != nil || doc.Revision != base.Revision+1 || doc.Commit != applied.Commit || string(doc.Value) != `{"status":"done"}` {
		t.Fatalf("document after retry: %+v, %v", doc, err)
	}
	commits, err := r.WatchCommits(doc.Commit - 1)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := commits.Next(ctx)
	if err != nil || commit.Seq != doc.Commit || len(commit.Tasks) != 1 || commit.Tasks[0] != id ||
		len(commit.Documents) != 1 || commit.Documents[0].Revision != doc.Revision {
		t.Fatalf("publication: %+v, %v", commit, err)
	}
	if rolledBackAt != applied.Commit {
		t.Fatalf("rollback used commit %d, retry committed at %d", rolledBackAt, applied.Commit)
	}
}

func initPatchDocument(t *testing.T, ctx context.Context, r *durable.Runtime, def durable.DocumentDefinition, data string) durable.Document {
	t.Helper()
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(def, json.RawMessage(data))
	}); err != nil {
		t.Fatal(err)
	}
	doc, err := r.Snapshot(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func preparePatch(t *testing.T, def durable.DocumentDefinition, doc durable.Document, edit func(*durable.DocumentDraft) error) durable.DocumentPatch {
	t.Helper()
	d, err := durable.NewDocumentDraft(def, doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := edit(d); err != nil {
		t.Fatal(err)
	}
	patch, err := d.Prepare()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Replace(nil); err == nil {
		t.Fatal("prepared draft still accepts edits")
	}
	return patch
}

func requirePatchConflict(t *testing.T, err error, kind durable.PatchConflictKind) *durable.PatchConflict {
	t.Helper()
	var conflict *durable.PatchConflict
	if !errors.Is(err, durable.ErrConflict) || !errors.As(err, &conflict) || conflict.Kind != kind {
		t.Fatalf("expected %s conflict, got %v", kind, err)
	}
	return conflict
}

func assertPatchValue(t *testing.T, ctx context.Context, r *durable.Runtime, patch durable.DocumentPatch, want string) {
	t.Helper()
	got, err := r.ApplyDocumentPatch(ctx, patch)
	if err != nil || string(got.Value) != want {
		t.Fatalf("patched value: %s, %v, want %s", got.Value, err, want)
	}
}

func TestDocumentPatchCoalescedRevision(t *testing.T) {
	ctx := context.Background()
	r := openRuntime(t, filepath.Join(t.TempDir(), "coalesced.sqlite"))
	def := durable.DocumentDefinition{Key: "coalesced", Version: 1}
	base := initPatchDocument(t, ctx, r, def, `{"a":0,"b":0,"c":0}`)
	makePatch := func(key string) durable.DocumentPatch {
		return preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
			return d.Set(durable.DocumentPath{key}, 1)
		})
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		for _, key := range []string{"a", "b"} {
			if _, err := tx.ApplyDocumentPatch(makePatch(key)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b"} {
		_, err := r.ApplyDocumentPatch(ctx, makePatch(key))
		conflict := requirePatchConflict(t, err, durable.PatchOverlappingWrite)
		if conflict.ChangedRevision != 2 || conflict.ChangedPath != "/"+key {
			t.Fatalf("coalesced conflict: %+v", conflict)
		}
	}

	current, err := r.Snapshot(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	draft := func(key string) durable.DocumentPatch {
		return preparePatch(t, def, current, func(d *durable.DocumentDraft) error {
			return d.Set(durable.DocumentPath{key}, 2)
		})
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.ApplyDocumentPatch(draft("a")); err != nil {
			return err
		}
		return tx.PutDocument(def, json.RawMessage(`{"a":2,"b":1,"c":0}`))
	}); err != nil {
		t.Fatal(err)
	}
	_, err = r.ApplyDocumentPatch(ctx, draft("c"))
	conflict := requirePatchConflict(t, err, durable.PatchOverlappingWrite)
	if conflict.ChangedRevision != 3 || conflict.ChangedPath != "" {
		t.Fatalf("whole-document write conflict: %+v", conflict)
	}
}

func TestDocumentPatchMigratedBaseline(t *testing.T) {
	ctx := context.Background()
	r, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	old := durable.DocumentDefinition{Key: "versioned", Version: 1}
	initPatchDocument(t, ctx, r, old, `{"old":1}`)
	def := durable.DocumentDefinition{Key: old.Key, Version: 2, Migrate: func(raw json.RawMessage, _ int) (any, error) {
		var state struct {
			Old int `json:"old"`
		}
		err := json.Unmarshal(raw, &state)
		return map[string]int{"new": state.Old}, err
	}}
	base, err := r.Snapshot(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	stale := preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Set(durable.DocumentPath{"other"}, 2)
	})
	assertPatchValue(t, ctx, r, preparePatch(t, def, base, func(d *durable.DocumentDraft) error {
		return d.Replace(map[string]int{"new": 3})
	}), `{"new":3}`)
	_, err = r.ApplyDocumentPatch(ctx, stale)
	conflict := requirePatchConflict(t, err, durable.PatchVersionChanged)
	if !errors.Is(err, durable.ErrDocumentVersion) || conflict.BaseVersion != 1 || conflict.CurrentVersion != 2 {
		t.Fatalf("version conflict: %+v", conflict)
	}

	current, err := r.Snapshot(ctx, def)
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := r.ApplyDocumentPatch(ctx, preparePatch(t, def, current, func(*durable.DocumentDraft) error { return nil }))
	if err != nil || unchanged.Revision != current.Revision {
		t.Fatalf("empty patch: %+v, %v", unchanged, err)
	}
}
