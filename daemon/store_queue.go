package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/internal/policy"
)

// AddScheduledJob creates or replaces a scheduled job.
func (s *Store) AddScheduledJob(ctx context.Context, job ScheduledJob) (ScheduledJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	if strings.TrimSpace(job.CWD) != "" {
		job.CWD = NormalizeSessionCWD(job.CWD)
	}
	if job.ExecMode == "" {
		job.ExecMode = string(policy.SandboxWorkspaceWrite)
	}
	interruptedPolicy, _, err := parseOptionalInterruptedPolicy(job.InterruptedPolicy)
	if err != nil {
		return ScheduledJob{}, fmt.Errorf("scheduled job %s: invalid interrupted_policy %q: %w", job.ID, job.InterruptedPolicy, err)
	}
	job.InterruptedPolicy = interruptedPolicy
	if job.CreatedAt == "" {
		job.CreatedAt = formatTS(now)
	}
	if strings.TrimSpace(job.NextRunAt) == "" {
		nextAt, err := ParseSchedule(job.Schedule, now)
		if err != nil {
			return ScheduledJob{}, fmt.Errorf("scheduled job %s: %w", job.ID, err)
		}
		job.NextRunAt = formatTS(nextAt)
	}
	job.UpdatedAt = formatTS(now)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO scheduled_jobs (
			id, name, schedule, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, enabled, next_run_at, last_run_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			schedule = excluded.schedule,
			cwd = excluded.cwd,
			prompt = excluded.prompt,
			exec_mode = excluded.exec_mode,
			model = excluded.model,
			policy_json = excluded.policy_json,
			interrupted_policy = excluded.interrupted_policy,
			enabled = excluded.enabled,
			next_run_at = excluded.next_run_at,
			updated_at = excluded.updated_at`,
		job.ID, job.Name, job.Schedule, job.CWD, job.Prompt, job.ExecMode,
		job.Model, job.PolicyJSON, string(job.InterruptedPolicy), boolToInt(job.Enabled), job.NextRunAt, job.LastRunAt, job.CreatedAt, job.UpdatedAt,
	)
	if err == nil {
		s.markJobsMutatedLocked()
	}
	return job, err
}

// ListScheduledJobs returns all configured scheduled jobs.
func (s *Store) ListScheduledJobs(ctx context.Context) ([]ScheduledJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, schedule, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, enabled, next_run_at, last_run_at, created_at, updated_at
		FROM scheduled_jobs ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ScheduledJob
	for rows.Next() {
		var (
			j                 ScheduledJob
			interruptedPolicy string
			en                int
		)
		if err := rows.Scan(&j.ID, &j.Name, &j.Schedule, &j.CWD, &j.Prompt, &j.ExecMode, &j.Model, &j.PolicyJSON, &interruptedPolicy, &en, &j.NextRunAt, &j.LastRunAt, &j.CreatedAt, &j.UpdatedAt); err != nil {
			return nil, err
		}
		j.InterruptedPolicy = InterruptedRecoveryPolicy(interruptedPolicy)
		j.Enabled = en != 0
		out = append(out, j)
	}
	return out, rows.Err()
}

// DeleteScheduledJob deletes a scheduled job by ID.
func (s *Store) DeleteScheduledJob(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.ExecContext(ctx, `DELETE FROM scheduled_jobs WHERE id = ?`, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.markJobsMutatedLocked()
	}
	return n > 0, nil
}

// AdvanceDueJobs atomically advances due scheduled_jobs.next_run_at and inserts
// deterministic event_queue entries via INSERT OR IGNORE in a SINGLE transaction.
func (s *Store) AdvanceDueJobs(ctx context.Context, now time.Time, computeNext func(schedule string, from time.Time) (time.Time, error)) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	nowStr := formatTS(now)
	dv, err := s.dataVersionLocked(ctx)
	if err != nil {
		return 0, err
	}
	curVer := dbTableVersion{localSeq: s.jobsSeq, dataVersion: dv}
	if s.jobsNextValid && s.jobsNextVer == curVer {
		if !s.jobsHasEnabled || nowStr < s.jobsEarliestTS {
			return 0, nil
		}
	} else {
		var minNext sql.NullString
		if err := s.db.QueryRowContext(ctx, `SELECT MIN(next_run_at) FROM scheduled_jobs WHERE enabled != 0`).Scan(&minNext); err != nil {
			return 0, err
		}
		s.jobsNextValid = true
		s.jobsNextVer = curVer
		s.jobsHasEnabled = minNext.Valid
		s.jobsEarliestTS = minNext.String
		if !s.jobsHasEnabled || nowStr < s.jobsEarliestTS {
			return 0, nil
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id, name, schedule, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, next_run_at
		FROM scheduled_jobs
		WHERE enabled != 0 AND next_run_at <= ?
		ORDER BY next_run_at ASC`, nowStr)
	if err != nil {
		return 0, err
	}
	type dueJob struct {
		id, name, schedule, cwd, prompt, execMode, model, policyJSON, interruptedPolicy, nextRunAt string
	}
	var due []dueJob
	for rows.Next() {
		var d dueJob
		if err := rows.Scan(&d.id, &d.name, &d.schedule, &d.cwd, &d.prompt, &d.execMode, &d.model, &d.policyJSON, &d.interruptedPolicy, &d.nextRunAt); err != nil {
			_ = rows.Close()
			return 0, err
		}
		due = append(due, d)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	if len(due) == 0 {
		return 0, nil
	}

	inserted := 0
	for _, j := range due {
		execMode := strings.TrimSpace(j.execMode)
		if execMode == "" {
			execMode = string(policy.SandboxWorkspaceWrite)
		}
		eventID := fmt.Sprintf("job:%s:%s", j.id, j.nextRunAt)
		res, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_queue (
				id, job_id, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, status, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			eventID, j.id, j.cwd, j.prompt, execMode, j.model, j.policyJSON, j.interruptedPolicy, QueueStatusQueued, nowStr, nowStr,
		)
		if err != nil {
			return 0, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			inserted++
		}
		nextAt, err := computeNext(j.schedule, now)
		if err != nil {
			return 0, fmt.Errorf("job %s invalid schedule %q: %w", j.id, j.schedule, err)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE scheduled_jobs SET next_run_at = ?, last_run_at = ?, updated_at = ? WHERE id = ?`,
			formatTS(nextAt), nowStr, nowStr, j.id,
		); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	s.markJobsMutatedLocked()
	if inserted > 0 {
		s.markQueueMutatedLocked()
	}
	return inserted, nil
}

// EnqueueEvent idempotently inserts one event into event_queue (default exec_mode = workspace-write).
func (s *Store) EnqueueEvent(ctx context.Context, ev QueueEvent) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	if strings.TrimSpace(ev.CWD) != "" {
		ev.CWD = NormalizeSessionCWD(ev.CWD)
	}
	if strings.TrimSpace(ev.ExecMode) == "" {
		ev.ExecMode = string(policy.SandboxWorkspaceWrite)
	}
	interruptedPolicy, _, err := parseOptionalInterruptedPolicy(ev.InterruptedPolicy)
	if err != nil {
		return false, fmt.Errorf("queue event %s: invalid interrupted_policy %q: %w", ev.ID, ev.InterruptedPolicy, err)
	}
	ev.InterruptedPolicy = interruptedPolicy
	if ev.CreatedAt == "" {
		ev.CreatedAt = now
	}
	ev.UpdatedAt = now
	res, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO event_queue (
			id, job_id, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.ID, ev.JobID, ev.CWD, ev.Prompt, ev.ExecMode, ev.Model, ev.PolicyJSON, string(ev.InterruptedPolicy), QueueStatusQueued, ev.CreatedAt, ev.UpdatedAt,
	)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.markQueueMutatedLocked()
	}
	return n > 0, nil
}

const queueEventCols = `
	id, job_id, cwd, prompt, exec_mode, model, policy_json, interrupted_policy, status,
	session_id, session_db, journal_dir, active_attempt_key, result_summary, error,
	created_at, updated_at, settled_at`

func scanQueueEvent(row interface{ Scan(...any) error }) (QueueEvent, error) {
	var (
		e                 QueueEvent
		interruptedPolicy string
	)
	err := row.Scan(
		&e.ID, &e.JobID, &e.CWD, &e.Prompt, &e.ExecMode, &e.Model, &e.PolicyJSON, &interruptedPolicy, &e.Status,
		&e.SessionID, &e.SessionDB, &e.JournalDir, &e.ActiveAttemptKey, &e.ResultSummary, &e.Error,
		&e.CreatedAt, &e.UpdatedAt, &e.SettledAt,
	)
	e.InterruptedPolicy = InterruptedRecoveryPolicy(interruptedPolicy)
	return e, err
}

// ClaimNextQueuedEvent atomically claims the oldest queued event whose cwd has
// no other running event, writing deterministic session_id/session_db/journal_dir
// and active_attempt_key=eventID in one transaction.
func (s *Store) ClaimNextQueuedEvent(
	ctx context.Context,
	derivePaths func(eventID, cwd string) (sessionID, sessionDB, journalDir string),
) (QueueEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dv, err := s.dataVersionLocked(ctx)
	if err != nil {
		return QueueEvent{}, false, err
	}
	curVer := dbTableVersion{localSeq: s.queueSeq, dataVersion: dv}
	if s.claimEmptyOK && s.claimEmptyVer == curVer && s.claimEmptyRuns == s.runsSeq {
		return QueueEvent{}, false, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return QueueEvent{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(ctx, `
		SELECT `+queueEventCols+`
		FROM event_queue q
		WHERE q.status = ?
		  AND NOT EXISTS (
			SELECT 1 FROM event_queue r WHERE r.status = ? AND r.cwd = q.cwd
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM durable_loops dl WHERE dl.state = ? AND dl.cwd = q.cwd
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM supervised_runs sr
			WHERE sr.source IN ('queue', 'loop') AND sr.cwd = q.cwd AND sr.state IN (?, ?, ?)
		  )
		ORDER BY q.created_at ASC, q.id ASC
		LIMIT 1`, QueueStatusQueued, QueueStatusRunning, LoopStateActive, RunStateActive, RunStateBackoff, RunStateParked)
	ev, err := scanQueueEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		var queuedMarker int
		qErr := tx.QueryRowContext(ctx, `SELECT 1 FROM event_queue WHERE status = ? LIMIT 1`, QueueStatusQueued).Scan(&queuedMarker)
		if errors.Is(qErr, sql.ErrNoRows) {
			s.claimEmptyOK = true
			s.claimEmptyVer = curVer
			s.claimEmptyRuns = s.runsSeq
		} else if qErr != nil {
			return QueueEvent{}, false, qErr
		}
		return QueueEvent{}, false, nil
	}
	if err != nil {
		return QueueEvent{}, false, err
	}
	sessionID, sessionDB, journalDir := derivePaths(ev.ID, ev.CWD)
	execMode := strings.TrimSpace(ev.ExecMode)
	if execMode == "" {
		execMode = string(policy.SandboxWorkspaceWrite)
	}
	now := formatTS(time.Now())
	res, err := tx.ExecContext(ctx, `
		UPDATE event_queue
		SET status = ?, session_id = ?, session_db = ?, journal_dir = ?,
		    active_attempt_key = ?, exec_mode = ?, updated_at = ?
		WHERE id = ? AND status = ?`,
		QueueStatusRunning, sessionID, sessionDB, journalDir, ev.ID, execMode, now, ev.ID, QueueStatusQueued,
	)
	if err != nil {
		return QueueEvent{}, false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return QueueEvent{}, false, nil
	}
	ev.Status = QueueStatusRunning
	ev.SessionID = sessionID
	ev.SessionDB = sessionDB
	ev.JournalDir = journalDir
	ev.ActiveAttemptKey = ev.ID
	ev.ExecMode = execMode
	ev.UpdatedAt = now
	if err := tx.Commit(); err != nil {
		return QueueEvent{}, false, err
	}
	s.markQueueMutatedLocked()
	return ev, true, nil
}

// GetQueueEvent fetches a single event by ID.
func (s *Store) GetQueueEvent(ctx context.Context, id string) (QueueEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ev, err := scanQueueEvent(s.db.QueryRowContext(ctx, `SELECT `+queueEventCols+` FROM event_queue WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return QueueEvent{}, false, nil
	}
	if err != nil {
		return QueueEvent{}, false, err
	}
	return ev, true, nil
}

// ListQueueEvents lists queue events optionally filtered by status.
func (s *Store) ListQueueEvents(ctx context.Context, statuses ...string) ([]QueueEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	onlyRunning := len(statuses) == 1 && statuses[0] == QueueStatusRunning
	var curVer dbTableVersion
	if onlyRunning {
		dv, err := s.dataVersionLocked(ctx)
		if err != nil {
			return nil, err
		}
		curVer = dbTableVersion{localSeq: s.queueSeq, dataVersion: dv}
		if s.runningEmptyOK && s.runningEmptyVer == curVer {
			return nil, nil
		}
	}
	query := `SELECT ` + queueEventCols + ` FROM event_queue`
	var args []any
	if len(statuses) > 0 {
		placeholders := make([]string, len(statuses))
		for i, st := range statuses {
			placeholders[i] = "?"
			args = append(args, st)
		}
		query += ` WHERE status IN (` + strings.Join(placeholders, ",") + `)`
	}
	query += ` ORDER BY created_at ASC, id ASC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []QueueEvent
	for rows.Next() {
		ev, err := scanQueueEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if onlyRunning && len(out) == 0 {
		s.runningEmptyOK = true
		s.runningEmptyVer = curVer
	}
	return out, nil
}

// SettleQueueEvent settles a running queue event at most once.
func (s *Store) SettleQueueEvent(ctx context.Context, id, finalStatus, summary, errMsg string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	res, err := s.db.ExecContext(ctx, `
		UPDATE event_queue
		SET status = ?, result_summary = ?, error = ?, settled_at = ?, updated_at = ?
		WHERE id = ? AND status = ?`,
		finalStatus, summary, errMsg, now, now, id, QueueStatusRunning,
	)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.markQueueMutatedLocked()
	}
	return n > 0, nil
}

// SetEventObserver registers an in-process observer notified after every
// persisted RecordEvent insert (always invoked after releasing s.mu).
func (s *Store) SetEventObserver(fn func(DaemonEvent)) {
	if s == nil {
		return
	}
	s.eventPubMu.Lock()
	s.onEvent = fn
	s.eventPubMu.Unlock()
}

// RecordEvent appends a structured operational event into daemon_events.
func (s *Store) RecordEvent(ctx context.Context, component, kind, sessionID, message, errMsg string, meta map[string]any) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	metaJSON := "{}"
	if len(meta) > 0 {
		b, err := json.Marshal(meta)
		if err != nil {
			slog.Warn("daemon: marshal event meta", "component", component, "kind", kind, "session_id", sessionID, "error", err)
		} else {
			metaJSON = string(b)
		}
	}
	at := formatTS(time.Now())

	s.mu.Lock()
	if s.db == nil {
		s.mu.Unlock()
		return
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO daemon_events (at, component, kind, session_id, message, error, meta_json)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		at, component, kind, sessionID, message, errMsg, metaJSON,
	)
	if err != nil {
		s.mu.Unlock()
		slog.Warn("daemon: record event", "component", component, "kind", kind, "session_id", sessionID, "error", err)
		return
	}
	id, idErr := res.LastInsertId()
	var publishSeq uint64
	if idErr == nil {
		s.eventPubMu.Lock()
		if s.onEvent != nil {
			if s.eventPubCond == nil {
				s.eventPubCond = sync.NewCond(&s.eventPubMu)
			}
			s.enqueuedEventSeq++
			publishSeq = s.enqueuedEventSeq
			s.pendingEvents = append(s.pendingEvents, pendingDaemonEvent{
				seq: publishSeq,
				event: DaemonEvent{
					ID:        id,
					At:        at,
					Component: component,
					Kind:      kind,
					SessionID: sessionID,
					Message:   message,
					Error:     errMsg,
					MetaJSON:  metaJSON,
				},
			})
		}
		s.eventPubMu.Unlock()
	}
	s.mu.Unlock()

	if idErr != nil {
		slog.Warn("daemon: read event last_insert_id", "component", component, "kind", kind, "session_id", sessionID, "error", idErr)
		return
	}
	if publishSeq != 0 {
		s.drainPendingEvents(publishSeq)
	}
}

// drainPendingEvents publishes enqueued DaemonEvents in strict SQLite
// insertion order while invoking s.onEvent outside both s.mu and s.eventPubMu.
func (s *Store) drainPendingEvents(targetSeq uint64) {
	s.eventPubMu.Lock()
	for s.drainingEvents && s.publishedEventSeq < targetSeq {
		s.eventPubCond.Wait()
	}
	if s.publishedEventSeq >= targetSeq {
		s.eventPubMu.Unlock()
		return
	}
	s.drainingEvents = true
	locked := true
	defer func() {
		if !locked {
			s.eventPubMu.Lock()
		}
		s.drainingEvents = false
		if s.eventPubCond != nil {
			s.eventPubCond.Broadcast()
		}
		s.eventPubMu.Unlock()
	}()

	for len(s.pendingEvents) > 0 {
		item := s.pendingEvents[0]
		s.pendingEvents[0] = pendingDaemonEvent{}
		s.pendingEvents = s.pendingEvents[1:]
		if len(s.pendingEvents) == 0 {
			s.pendingEvents = nil
		}
		obs := s.onEvent
		locked = false
		s.eventPubMu.Unlock()

		if obs != nil {
			obs(item.event)
		}

		s.eventPubMu.Lock()
		locked = true
		s.publishedEventSeq = item.seq
	}
}

// ListDaemonEventsAfter returns daemon_events with id > afterID in ascending id order.
func (s *Store) ListDaemonEventsAfter(ctx context.Context, afterID int64, limit int, component string) ([]DaemonEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	component = strings.TrimSpace(component)
	var (
		rows *sql.Rows
		err  error
	)
	if component != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, at, component, kind, session_id, message, error, meta_json
			FROM daemon_events WHERE id > ? AND component = ? ORDER BY id ASC LIMIT ?`, afterID, component, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, at, component, kind, session_id, message, error, meta_json
			FROM daemon_events WHERE id > ? ORDER BY id ASC LIMIT ?`, afterID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer closeRows(rows, "ListDaemonEventsAfter")
	var out []DaemonEvent
	for rows.Next() {
		var ev DaemonEvent
		if err := rows.Scan(&ev.ID, &ev.At, &ev.Component, &ev.Kind, &ev.SessionID, &ev.Message, &ev.Error, &ev.MetaJSON); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListDaemonEvents returns the newest tail daemon_events (oldest-to-newest order).
func (s *Store) ListDaemonEvents(ctx context.Context, tail int, component string) ([]DaemonEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tail <= 0 {
		tail = 50
	}
	if tail > 1000 {
		tail = 1000
	}
	component = strings.TrimSpace(component)
	var (
		rows *sql.Rows
		err  error
	)
	if component != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, at, component, kind, session_id, message, error, meta_json
			FROM daemon_events WHERE component = ? ORDER BY id DESC LIMIT ?`, component, tail)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, at, component, kind, session_id, message, error, meta_json
			FROM daemon_events ORDER BY id DESC LIMIT ?`, tail)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []DaemonEvent
	for rows.Next() {
		var ev DaemonEvent
		if err := rows.Scan(&ev.ID, &ev.At, &ev.Component, &ev.Kind, &ev.SessionID, &ev.Message, &ev.Error, &ev.MetaJSON); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Reverse(out)
	return out, nil
}
