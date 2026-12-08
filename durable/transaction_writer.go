package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

const maxPendingCommits = 256

type sqlMutation struct {
	query string
	args  []any
}

type commitRequest struct {
	start  chan *commitGroup
	staged chan *commitJob
	result chan error
}

type commitJob struct {
	request     *commitRequest
	documents   map[documentKey]struct{}
	otherWrites bool
	held        map[documentKey]heldDocument
	consumed    map[documentKey]heldDocument
	cancelIDs   []TaskID
	dirty       bool
	err         error
}

// A group owns the only SQLite connection while it contains callbacks whose
// savepoints have settled. Conflicting access commits and publishes its prefix.
type commitGroup struct {
	runtime   *Runtime
	raw       *sql.Tx
	savepoint bool
	jobs      []*commitJob
}

func (r *Runtime) runtimeErrorLocked(stopping bool) error {
	if r.storageErr != nil {
		return r.storageErr
	}
	if r.closed && !stopping {
		return ErrClosed
	}
	return nil
}

// TransactionWithOptions applies change atomically with the chosen persistence.
// Callbacks run in order. Use Tx methods inside a callback for dependent reads.
func (r *Runtime) TransactionWithOptions(ctx context.Context, opts CommitOptions, change func(*Tx) error) error {
	r.writes.RLock()
	defer r.writes.RUnlock()
	return r.transactionWithOptions(ctx, opts, change, false)
}

func (r *Runtime) transactionWithOptions(ctx context.Context, opts CommitOptions, change func(*Tx) error, stopping bool) error {
	within, err := r.commitDeadline(opts)
	if err != nil {
		return err
	}
	r.mu.Lock()
	err = r.runtimeErrorLocked(stopping)
	r.mu.Unlock()
	if err != nil {
		return err
	}
	select {
	case r.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	request := &commitRequest{
		start: make(chan *commitGroup, 1), staged: make(chan *commitJob, 1), result: make(chan error, 1),
	}
	r.commits <- request
	job := &commitJob{request: request}
	var group *commitGroup
	select {
	case group = <-request.start:
	case <-ctx.Done():
		job.err = ctx.Err()
		request.staged <- job
		return job.err
	}
	// Run callbacks on the caller's goroutine. Even a panic or Goexit releases
	// the savepoint and lets the writer deliver the remaining outcomes.
	func() {
		defer func() { request.staged <- job }()
		r.mu.Lock()
		job.err = r.runtimeErrorLocked(stopping)
		r.mu.Unlock()
		if job.err == nil {
			job.err = group.stage(ctx, within, change, job)
		}
	}()
	return <-request.result
}

func (r *Runtime) writeCommits() {
	defer close(r.writerDone)
	group := commitGroup{runtime: r}
	for request := range r.commits {
		for {
			request.start <- &group
			job := <-request.staged
			group.jobs = append(group.jobs, job)
			select {
			case next := <-r.commits:
				if next != nil {
					request = next
					continue
				}
				_ = group.publish() // errors are delivered to each job's result channel and recorded via failStorage
				return
			default:
				_ = group.publish() // errors are delivered to each job's result channel and recorded via failStorage
			}
			break
		}
	}
}

func (g *commitGroup) start(ctx context.Context) error {
	if g.raw == nil {
		if err := g.runtime.lockPublished(ctx); err != nil {
			return err
		}
		raw, err := g.runtime.db.BeginTx(context.WithoutCancel(ctx), nil)
		if err != nil {
			g.runtime.unlockPublished()
			return g.runtime.failStorage(err)
		}
		g.raw = raw
		g.savepoint = false
		return nil
	}
	if _, err := g.raw.Exec("SAVEPOINT durable_job"); err != nil {
		return g.runtime.failStorage(err)
	}
	g.savepoint = true
	return nil
}

func (g *commitGroup) rollbackJob() error {
	if !g.savepoint {
		err := g.raw.Rollback()
		g.raw = nil
		g.runtime.unlockPublished()
		if err != nil {
			return g.runtime.failStorage(err)
		}
		return nil
	}

	// SQLite's ROLLBACK TO retains the savepoint until RELEASE.
	if _, err := g.raw.Exec("ROLLBACK TO durable_job"); err != nil {
		return g.runtime.failStorage(err)
	}
	if _, err := g.raw.Exec("RELEASE durable_job"); err != nil {
		return g.runtime.failStorage(err)
	}
	return nil
}

func (g *commitGroup) stage(ctx context.Context, within commitWindow, change func(*Tx) error, job *commitJob) (stageErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := g.start(ctx); err != nil {
		return err
	}
	if within.deferred && !g.savepoint {
		if err := g.start(ctx); err != nil {
			return err
		}
	}
	tx := &Tx{runtime: g.runtime, ctx: ctx, sql: g.raw, group: g, allowDefer: within.deferred}
	settled := false
	defer func() {
		tx.ended = true
		if !settled && g.raw != nil {
			if err := g.rollbackJob(); err != nil {
				stageErr = errors.Join(stageErr, err)
			}
		}
	}()
	if err := change(tx); err != nil {
		return err
	}
	tx.ended = true
	if err := ctx.Err(); err != nil {
		return err
	}
	// Cancellation after callback settlement cannot undo an admitted commit.
	tx.ctx = context.WithoutCancel(ctx)
	if err := tx.finish(); err != nil {
		return err
	}
	held := tx.deferredWrites(within)
	if held == nil && tx.dirty {
		if err := tx.storeAcquired(); err != nil {
			return err
		}
		if err := tx.recordPublication(); err != nil {
			return err
		}
	}
	if held != nil {
		if err := g.rollbackJob(); err != nil {
			settled = true
			return err
		}
		job.held = held
	} else {
		if g.savepoint {
			if _, err := g.raw.Exec("RELEASE durable_job"); err != nil {
				return g.runtime.failStorage(err)
			}
		}
		if tx.dirty {
			job.dirty = true
			job.consumed = tx.acquired
			job.otherWrites = tx.otherWrites
			job.cancelIDs = tx.cancelIDs
		}
	}
	settled = true
	if len(tx.docChanges) != 0 {
		job.documents = make(map[documentKey]struct{}, len(tx.docChanges))
		for _, change := range tx.docChanges {
			job.documents[keyFor(change.Record)] = struct{}{}
		}
	}
	return nil
}

func (tx *Tx) awaitPublication(key *documentKey) error {
	if tx.group == nil {
		return nil
	}
	for _, job := range tx.group.jobs {
		if !job.dirty && len(job.held) == 0 {
			continue
		}
		if key == nil || job.otherWrites {
			return tx.group.split(tx)
		}
		if _, touchesKey := job.documents[*key]; touchesKey {
			return tx.group.split(tx)
		}
	}
	return nil
}

func (g *commitGroup) split(tx *Tx) error {
	if err := g.rollbackJob(); err != nil {
		return err
	}
	if err := g.publish(); err != nil {
		return err
	}
	if err := g.start(tx.ctx); err != nil {
		return err
	}
	if tx.allowDefer {
		if err := g.start(tx.ctx); err != nil {
			return err
		}
	}
	tx.sql = g.raw
	// Earlier statements were on disjoint keys. Their generated IDs are
	// stable because the preceding savepoints have now committed unchanged.
	replayCtx := context.WithoutCancel(tx.ctx)
	for _, m := range tx.statements {
		if _, err := tx.sql.ExecContext(replayCtx, m.query, m.args...); err != nil {
			return g.runtime.failStorage(err)
		}
	}
	return nil
}

func (g *commitGroup) publish() error {
	r := g.runtime
	r.mu.Lock()
	err := r.storageErr
	r.mu.Unlock()
	if g.raw != nil {
		if err != nil {
			_ = g.raw.Rollback() // best-effort rollback when storage already failed
		} else if commitErr := g.raw.Commit(); commitErr != nil {
			err = r.failStorage(commitErr)
		}
		if err == nil {
			for _, job := range g.jobs {
				r.publishCommit(job)
			}
			r.updateDeferredTimer()
		}
		g.raw = nil
		r.unlockPublished()
	}
	for _, job := range g.jobs {
		if err != nil {
			job.request.result <- err
		} else {
			job.request.result <- job.err
		}
		<-r.slots
	}
	clear(g.jobs)
	g.jobs = g.jobs[:0]
	return err
}

func (r *Runtime) publishCommit(job *commitJob) {
	if !job.dirty && len(job.held) == 0 {
		return
	}
	for key := range job.consumed {
		delete(r.held, key)
	}
	for key, held := range job.held {
		r.liveSerial++
		held.serial = r.liveSerial
		r.held[key] = held
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range job.cancelIDs {
		if phase, ok := r.active[id]; ok && !phase.aborting {
			phase.cancel(ErrTaskCanceled)
		}
	}
	if !r.closed {
		r.notifyLocked()
	}
}

func (r *Runtime) failStorage(cause error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.storageErr == nil {
		r.storageErr = fmt.Errorf("%w: %w", ErrRuntimeFailed, cause)
		if r.foregroundRun.stop != nil {
			r.foregroundRun.stop()
		}
		if r.backgroundRun.stop != nil {
			r.backgroundRun.stop()
		}
		if !r.closed {
			r.notifyLocked()
		}
	}
	return r.storageErr
}

func (r *Runtime) lockPublished(ctx context.Context) error {
	select {
	case r.published <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) unlockPublished() { <-r.published }

func (r *Runtime) lockRead(ctx context.Context) error {
	if err := r.lockPublished(ctx); err != nil {
		return err
	}
	r.mu.Lock()
	err := r.runtimeErrorLocked(false)
	r.mu.Unlock()
	if err != nil {
		r.unlockPublished()
	}
	return err
}

type rowScanner interface{ Scan(...any) error }

type failedRow struct{ err error }

func (row failedRow) Scan(...any) error { return row.err }

type publishedRow struct {
	runtime *Runtime
	ctx     context.Context
	query   string
	args    []any
}

func (row publishedRow) Scan(dst ...any) error {
	r := row.runtime
	if err := r.lockRead(row.ctx); err != nil {
		return err
	}
	defer r.unlockPublished()
	return r.db.QueryRowContext(row.ctx, row.query, row.args...).Scan(dst...)
}

func (r *Runtime) queryPublished(ctx context.Context, query string, args ...any) rowScanner {
	return publishedRow{r, ctx, query, args}
}

func (tx *Tx) recordSQL(query string, args []any) {
	if tx.group == nil || len(tx.group.jobs) == 0 {
		return
	}
	copyArgs := make([]any, len(args))
	for i, arg := range args {
		switch value := arg.(type) {
		case []byte:
			copyArgs[i] = bytes.Clone(value)
		case json.RawMessage:
			copyArgs[i] = json.RawMessage(bytes.Clone(value))
		default:
			copyArgs[i] = arg
		}
	}
	tx.statements = append(tx.statements, sqlMutation{query: query, args: copyArgs})
}

func (tx *Tx) mutate(query string, args ...any) (sql.Result, error) {
	result, err := tx.sql.ExecContext(tx.ctx, query, args...)
	if err == nil {
		tx.recordSQL(query, args)
		count, countErr := result.RowsAffected()
		tx.dirty = tx.dirty || countErr != nil || count > 0
	}
	return result, err
}

func (tx *Tx) mutateReturning(dst any, query string, args ...any) error {
	if err := tx.sql.QueryRowContext(tx.ctx, query, args...).Scan(dst); err != nil {
		return err
	}
	tx.recordSQL(query, args)
	tx.dirty = true
	return nil
}

func (tx *Tx) exec(query string, args ...any) (sql.Result, error) {
	if err := tx.awaitPublication(nil); err != nil {
		return nil, err
	}
	result, err := tx.mutate(query, args...)
	if err == nil {
		count, countErr := result.RowsAffected()
		tx.otherWrites = tx.otherWrites || countErr != nil || count > 0
	}
	return result, err
}

func (tx *Tx) row(query string, args ...any) rowScanner {
	if err := tx.awaitPublication(nil); err != nil {
		return failedRow{err}
	}
	return tx.sql.QueryRowContext(tx.ctx, query, args...)
}

func (tx *Tx) query(query string, args ...any) (*sql.Rows, error) {
	if err := tx.awaitPublication(nil); err != nil {
		return nil, err
	}
	return tx.sql.QueryContext(tx.ctx, query, args...)
}
