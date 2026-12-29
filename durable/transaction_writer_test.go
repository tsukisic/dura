package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestCommitGroupSavepointVisibility(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var r *Runtime
			var err error
			if backend == "memory" {
				r, err = OpenMemory()
			} else {
				r, err = Open(filepath.Join(t.TempDir(), "group.sqlite"))
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			a := DocumentDefinition{Key: "a", Version: 1}
			b := DocumentDefinition{Key: "b", Version: 1}
			c := DocumentDefinition{Key: "c", Version: 1}
			rejected := DocumentDefinition{Key: "rejected", Version: 1}
			firstRaw := make(chan *sql.Tx, 1)
			release := make(chan struct{})
			firstDone := make(chan error, 1)
			go func() {
				firstDone <- r.Transaction(ctx, func(tx *Tx) error {
					if err := tx.PutDocument(a, "a"); err != nil {
						return err
					}
					firstRaw <- tx.sql
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
			var outer *sql.Tx
			select {
			case outer = <-firstRaw:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			badDone := make(chan error, 1)
			bad := errors.New("reject a savepoint")
			go func() {
				badDone <- r.Transaction(ctx, func(tx *Tx) error {
					if tx.sql != outer {
						return errors.New("disjoint callback missed the group")
					}
					if err := tx.PutDocument(rejected, "discard"); err != nil {
						return err
					}
					return bad
				})
			}()
			waitCommitRequests(t, ctx, r, 1)

			secondDone := make(chan error, 1)
			go func() {
				secondDone <- r.Transaction(ctx, func(tx *Tx) error {
					if tx.sql != outer {
						return errors.New("disjoint callback missed the group")
					}
					return tx.PutDocument(b, "b")
				})
			}()
			waitCommitRequests(t, ctx, r, 2)
			thirdDone := make(chan error, 1)
			go func() {
				thirdDone <- r.Transaction(ctx, func(tx *Tx) error {
					if err := tx.PutDocument(c, "c"); err != nil {
						return err
					}
					doc, err := tx.Document(a)
					if err != nil {
						return err
					}
					if tx.sql == outer || string(doc.Value) != `"a"` {
						return fmt.Errorf("dependent callback did not publish prefix: %s", doc.Value)
					}
					doc, err = tx.Document(c)
					if err == nil && string(doc.Value) != `"c"` {
						return fmt.Errorf("dependent callback lost prior write: %s", doc.Value)
					}
					return err
				})
			}()
			waitCommitRequests(t, ctx, r, 3)
			readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Millisecond)
			defer cancelRead()
			if _, err := r.Snapshot(readCtx, a); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("read while batch is open = %v", err)
			}
			close(release)
			for _, result := range []<-chan error{firstDone, secondDone, thirdDone} {
				if err := <-result; err != nil {
					t.Error(err)
				}
			}
			if err := <-badDone; !errors.Is(err, bad) {
				t.Fatal(err)
			}
			for i, want := range []DocumentDefinition{a, b, c} {
				got, err := r.Snapshot(ctx, want)
				if err != nil || got.Commit != CommitSeq(i+1) || string(got.Value) != `"`+want.Key+`"` {
					t.Fatalf("document %s = %+v (%s), %v", want.Key, got, got.Value, err)
				}
			}
			if _, err := r.Snapshot(ctx, rejected); !errors.Is(err, ErrNotFound) {
				t.Fatalf("rejected savepoint visible: %v", err)
			}
		})
	}
}

func waitCommitRequests(t *testing.T, ctx context.Context, r *Runtime, n int) {
	t.Helper()
	for len(r.commits) < n {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		runtime.Gosched()
	}
}

func TestCommitGroupProcessExitBoundary(t *testing.T) {
	t.Parallel()
	for _, boundary := range []string{"open", "stored"} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			file := filepath.Join(t.TempDir(), "group.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommitGroupProcess$")
			cmd.Env = append(os.Environ(), "DURA_GROUP_CRASH_FILE="+file, "DURA_GROUP_CRASH_BOUNDARY="+boundary)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 87 {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}
			r, err := Open(file)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			wantCommit := CommitSeq(1)
			if boundary == "stored" {
				wantCommit = 3
			}
			if graph, err := r.TaskGraph(ctx); err != nil || graph.Commit != wantCommit {
				t.Fatalf("latest commit = %d, %v, want %d", graph.Commit, err, wantCommit)
			}
			for _, key := range []string{"first", "second"} {
				doc, err := r.Snapshot(ctx, DocumentDefinition{Key: key, Version: 1})
				if boundary == "open" && !errors.Is(err, ErrNotFound) {
					t.Fatalf("open group published %s: %+v, %v", key, doc, err)
				}
				if boundary == "stored" && (err != nil || string(doc.Value) != `"`+key+`"`) {
					t.Fatalf("stored group lost %s: %+v, %v", key, doc, err)
				}
			}
		})
	}
}

func TestCommitGroupProcess(t *testing.T) {
	t.Parallel()
	file := os.Getenv("DURA_GROUP_CRASH_FILE")
	if file == "" {
		t.Skip("crash subprocess helper")
	}
	ctx := t.Context()
	r, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	put := func(tx *Tx, key string) error {
		return tx.PutDocument(DocumentDefinition{Key: key, Version: 1}, key)
	}
	if err := r.Transaction(ctx, func(tx *Tx) error { return put(tx, "baseline") }); err != nil {
		t.Fatal(err)
	}
	first := make(chan *sql.Tx, 1)
	release := make(chan struct{})
	done := make(chan error, 2)
	go func() {
		done <- r.Transaction(ctx, func(tx *Tx) error {
			if err := put(tx, "first"); err != nil {
				return err
			}
			first <- tx.sql
			<-release
			return nil
		})
	}()
	outer := <-first
	go func() {
		done <- r.Transaction(ctx, func(tx *Tx) error {
			if tx.sql != outer {
				return errors.New("writes did not enter the same SQLite group")
			}
			if err := put(tx, "second"); err != nil {
				return err
			}
			if os.Getenv("DURA_GROUP_CRASH_BOUNDARY") == "open" {
				os.Exit(87)
			}
			return nil
		})
	}()
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	waitCommitRequests(t, waitCtx, r, 1)
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	os.Exit(87)
}

func TestStorageFailureSealsRuntime(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "failed-commit.sqlite")
	r, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	def := DocumentDefinition{Key: "progress", Version: 1, History: HistorySnapshot}
	if err := r.Transaction(ctx, func(tx *Tx) error { return tx.PutDocument(def, "baseline") }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.ExecContext(ctx, "PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	if err := r.Transaction(ctx, func(tx *Tx) error { return tx.PutDocument(def, "should-fail") }); err == nil {
		t.Fatal("expected write under query_only=ON to fail")
	}
	if err := r.Close(); err != nil && !errors.Is(err, ErrRuntimeFailed) {
		t.Fatalf("close after failed write = %v", err)
	}
	reopened, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	doc, err := reopened.Snapshot(ctx, def)
	if err != nil || string(doc.Value) != `"baseline"` {
		t.Fatalf("reopened document = %+v (%s), %v", doc, doc.Value, err)
	}
}

func TestTxAfterCommitDiscardedOnRollbackAndOrderedOnCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	var order []string
	if err := r.Transaction(ctx, func(tx *Tx) error {
		tx.AfterCommit(func() { order = append(order, "rolled-back") })
		return errors.New("abort tx")
	}); err == nil {
		t.Fatal("expected rollback error")
	}
	if len(order) != 0 {
		t.Fatalf("AfterCommit ran on rollback: %v", order)
	}

	def := DocumentDefinition{Key: "order", Version: 1, History: HistorySnapshot}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		if err := tx.PutDocument(def, "v1"); err != nil {
			return err
		}
		tx.AfterCommit(func() { order = append(order, "first") })
		tx.AfterCommit(func() { order = append(order, "second") })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("AfterCommit order = %v, want [first second]", order)
	}
}

func TestTxAfterCommitRunsBeforeConflictingSplitTx(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	r, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	def := DocumentDefinition{Key: "live", Version: 1, History: HistorySnapshot}
	if err := r.Transaction(ctx, func(tx *Tx) error { return tx.PutDocument(def, "v0") }); err != nil {
		t.Fatal(err)
	}

	var epoch atomic.Int32
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	done := make(chan error, 2)

	// Job 1 writes "live" and registers an AfterCommit epoch bump.
	go func() {
		done <- r.Transaction(ctx, func(tx *Tx) error {
			if err := tx.PutDocument(def, "v1"); err != nil {
				return err
			}
			tx.AfterCommit(func() { epoch.Add(1) })
			close(firstEntered)
			<-releaseFirst
			return nil
		})
	}()
	<-firstEntered

	// Job 2 enters the same commit group and reads "live", forcing commitGroup.split.
	// Job 1's AfterCommit must run synchronously before Job 2's Document read returns.
	var seenEpoch int32
	go func() {
		done <- r.Transaction(ctx, func(tx *Tx) error {
			doc, err := tx.Document(def)
			if err != nil {
				return err
			}
			if string(doc.Value) != `"v1"` {
				return errors.New("split tx did not observe Job 1's committed document")
			}
			seenEpoch = epoch.Load()
			return nil
		})
	}()

	waitCommitRequests(t, ctx, r, 1)
	close(releaseFirst)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if seenEpoch != 1 {
		t.Fatalf("conflicting split tx saw epoch = %d before reading live doc, want 1", seenEpoch)
	}
}

func TestTerminalCallbackUsesLiveTransactionAndRollsBackItsJob(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r, err := Open(filepath.Join(t.TempDir(), "terminal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})

	rejected := errors.New("terminal callback denied")
	callbackDoc := DocumentDefinition{Key: "terminal-callback", Version: 1}
	phaseDoc := DocumentDefinition{Key: "terminal-phase", Version: 1}
	nextDoc := DocumentDefinition{Key: "next-job", Version: 1}
	var escaped *Tx
	var reject bool
	calls, published := 0, 0
	def := TaskDefinition{
		Kind: "terminal", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(context.Context, *TaskContext) error { return nil }},
		OnTerminal: func(tx *Tx, task Task) error {
			escaped = tx
			calls++
			if task.Status != Completed {
				return fmt.Errorf("callback got task in %s", task.Status)
			}
			if err := tx.PutDocument(callbackDoc, task.ID); err != nil {
				return err
			}
			tx.AfterCommit(func() { published++ })
			if reject {
				return rejected
			}
			return nil
		},
	}
	if err := r.Register(def); err != nil {
		t.Fatal(err)
	}
	id, err := r.Submit(ctx, Submission{Kind: def.Kind, Version: def.Version})
	if err != nil {
		t.Fatal(err)
	}
	phase, _, _, _, err := r.reserve(ctx, 0, scheduleAll, nil, nil)
	if err != nil || phase == nil {
		t.Fatalf("reserve: %v, %v", phase, err)
	}

	phase.ctx = ctx

	started := make(chan struct{})
	release := make(chan struct{})
	priorDone := make(chan error, 1)
	go func() {
		priorDone <- r.Transaction(ctx, func(*Tx) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	<-started
	reject = true
	finish := func(tx *Tx) error {
		if err := tx.PutDocument(phaseDoc, id); err != nil {
			return err
		}
		return tx.Complete("done")
	}
	badDone := make(chan error, 1)
	go func() { badDone <- phase.Commit(ctx, finish) }()
	waitCommitRequests(t, ctx, r, 1)
	nextDone := make(chan error, 1)
	go func() {
		nextDone <- r.Transaction(ctx, func(tx *Tx) error {
			return tx.PutDocument(nextDoc, "kept")
		})
	}()
	waitCommitRequests(t, ctx, r, 2)
	close(release)
	if err := <-badDone; !errors.Is(err, rejected) {
		t.Fatalf("reject terminal callback: %v", err)
	}
	if err := errors.Join(<-priorDone, <-nextDone); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || published != 0 {
		t.Fatalf("rolled back callback calls=%d, published=%d", calls, published)
	}
	for _, doc := range []DocumentDefinition{phaseDoc, callbackDoc} {
		if _, err := r.Snapshot(ctx, doc); !errors.Is(err, ErrNotFound) {
			t.Fatalf("rolled back document %q: %v", doc.Key, err)
		}
	}
	if doc, err := r.Snapshot(ctx, nextDoc); err != nil || string(doc.Value) != `"kept"` {
		t.Fatalf("following job = %s, %v", doc.Value, err)
	}
	if task, err := r.GetTask(ctx, id); err != nil || task.Status != Running {
		t.Fatalf("rolled back task = %+v, %v", task, err)
	}
	if _, err := escaped.GetTask(id); !errors.Is(err, ErrTransactionEnded) {
		t.Fatalf("escaped rolled back transaction: %v", err)
	}

	reject = false
	if err := phase.Commit(ctx, finish); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || published != 1 {
		t.Fatalf("terminal callback calls=%d, published=%d", calls, published)
	}
	if task, err := r.GetTask(ctx, id); err != nil || task.Status != Completed {
		t.Fatalf("committed task = %+v, %v", task, err)
	}
	if _, err := escaped.GetTask(id); !errors.Is(err, ErrTransactionEnded) {
		t.Fatalf("escaped committed transaction: %v", err)
	}
}
