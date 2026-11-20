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
	"testing"
	"time"
)

func TestCommitGroupSavepointVisibility(t *testing.T) {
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
			commits, err := r.WatchCommits(0)
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range []DocumentDefinition{a, b, c} {
				got, err := commits.Next(ctx)
				if err != nil || got.Seq != CommitSeq(i+1) || len(got.Documents) != 1 || got.Documents[0].Record.Key != want.Key {
					t.Fatalf("publication %d = %+v, %v", i, got, err)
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
	for _, boundary := range []string{"open", "stored"} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			file := filepath.Join(t.TempDir(), "group.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommitGroupProcess$")
			cmd.Env = append(os.Environ(), "GOPI_GROUP_CRASH_FILE="+file, "GOPI_GROUP_CRASH_BOUNDARY="+boundary)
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
			if commit, err := r.LatestCommit(ctx); err != nil || commit != wantCommit {
				t.Fatalf("latest commit = %d, %v, want %d", commit, err, wantCommit)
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
	file := os.Getenv("GOPI_GROUP_CRASH_FILE")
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
			if os.Getenv("GOPI_GROUP_CRASH_BOUNDARY") == "open" {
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

func TestDeferredStorageFailureSealsRuntime(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "failed-flush.sqlite")
	r, err := OpenWithOptions(file, Options{PersistWithin: DeferUntilFlush})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	def := DocumentDefinition{Key: "progress", Version: 1, History: HistoryLatest, Fork: ForkInitial}
	put := func(tx *Tx) error { return tx.PutDocument(def, "held") }
	if err := r.Transaction(ctx, func(tx *Tx) error { return tx.PutDocument(def, "baseline") }); err != nil {
		t.Fatal(err)
	}
	if err := r.TransactionWithOptions(ctx, CommitOptions{Persistence: PersistDeferred}, put); err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.ExecContext(ctx, "PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	if err := r.FlushDeferred(ctx); !errors.Is(err, ErrRuntimeFailed) {
		t.Fatalf("failed flush = %v", err)
	}
	if _, err := r.LatestCommit(ctx); !errors.Is(err, ErrRuntimeFailed) {
		t.Fatalf("read after failed flush = %v", err)
	}
	if err := r.Close(); !errors.Is(err, ErrRuntimeFailed) {
		t.Fatalf("close after failed flush = %v", err)
	}
	reopened, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	doc, err := reopened.Snapshot(ctx, def)
	if err != nil || doc.Deferred || string(doc.Value) != `"baseline"` {
		t.Fatalf("reopened document = %+v (%s), %v", doc, doc.Value, err)
	}
}
