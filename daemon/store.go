package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const daemonSchema = `
CREATE TABLE IF NOT EXISTS supervised_runs (
	session_id TEXT PRIMARY KEY,
	session_db TEXT NOT NULL UNIQUE,
	journal_dir TEXT NOT NULL DEFAULT '',
	cwd TEXT NOT NULL DEFAULT '',
	source TEXT NOT NULL DEFAULT 'acp',
	state TEXT NOT NULL DEFAULT 'idle',
	reason TEXT NOT NULL DEFAULT '',
	incident_seq INTEGER NOT NULL DEFAULT 0,
	acknowledged_intents_json TEXT NOT NULL DEFAULT '[]',
	model TEXT NOT NULL DEFAULT '',
	thinking_level TEXT NOT NULL DEFAULT '',
	active_exec_mode TEXT NOT NULL DEFAULT 'host',
	active_sandbox_policy_json TEXT NOT NULL DEFAULT '',
	active_sandbox_image_ref TEXT NOT NULL DEFAULT '',
	pending_exec_mode TEXT NOT NULL DEFAULT '',
	pending_sandbox_policy_json TEXT NOT NULL DEFAULT '',
	pending_sandbox_image_ref TEXT NOT NULL DEFAULT '',
	policy_snapshot_version INTEGER NOT NULL DEFAULT 0,
	active_policy_json TEXT NOT NULL DEFAULT '',
	pending_policy_json TEXT NOT NULL DEFAULT '',
	base_turn_key TEXT NOT NULL DEFAULT '',
	active_attempt_key TEXT NOT NULL DEFAULT '',
	attempt_count INTEGER NOT NULL DEFAULT 0,
	next_retry_at TEXT NOT NULL DEFAULT '',
	ephemeral_mcp_bound INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT '',
	schedule TEXT NOT NULL,
	cwd TEXT NOT NULL,
	prompt TEXT NOT NULL,
	exec_mode TEXT NOT NULL DEFAULT 'sandbox',
	sandbox_image TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	enabled INTEGER NOT NULL DEFAULT 1,
	next_run_at TEXT NOT NULL,
	last_run_at TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS event_queue (
	id TEXT PRIMARY KEY,
	job_id TEXT NOT NULL DEFAULT '',
	cwd TEXT NOT NULL,
	prompt TEXT NOT NULL,
	exec_mode TEXT NOT NULL DEFAULT 'sandbox',
	sandbox_image TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'queued',
	session_id TEXT NOT NULL DEFAULT '',
	session_db TEXT NOT NULL DEFAULT '',
	journal_dir TEXT NOT NULL DEFAULT '',
	active_attempt_key TEXT NOT NULL DEFAULT '',
	result_summary TEXT NOT NULL DEFAULT '',
	error TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	settled_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_event_queue_status_cwd ON event_queue (status, cwd, created_at);

CREATE TABLE IF NOT EXISTS outbox_notifications (
	stable_inbox_id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	session_id TEXT NOT NULL,
	reason TEXT NOT NULL,
	incident_seq INTEGER NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	payload_json TEXT NOT NULL DEFAULT '{}',
	created_at TEXT NOT NULL,
	delivered_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_outbox_undelivered ON outbox_notifications (delivered_at) WHERE delivered_at = '';

CREATE TABLE IF NOT EXISTS daemon_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	at TEXT NOT NULL,
	component TEXT NOT NULL,
	kind TEXT NOT NULL,
	session_id TEXT NOT NULL DEFAULT '',
	message TEXT NOT NULL,
	error TEXT NOT NULL DEFAULT '',
	meta_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_daemon_events_comp ON daemon_events (component, id DESC);
`

// Run state constants persisted in supervised_runs.state.
const (
	RunStateIdle           = "idle"
	RunStateActive         = "active"
	RunStateBackoff        = "backoff"
	RunStateCompleted      = "completed"
	RunStateFailed         = "failed"
	RunStateCanceled       = "canceled"
	RunStateNeedsAttention = "needs_attention"
)

// Queue status constants persisted in event_queue.status.
const (
	QueueStatusQueued         = "queued"
	QueueStatusRunning        = "running"
	QueueStatusCompleted      = "completed"
	QueueStatusFailed         = "failed"
	QueueStatusCanceled       = "canceled"
	QueueStatusNeedsAttention = "needs_attention"
)

func IsTerminalRunState(state string) bool {
	switch state {
	case RunStateCompleted, RunStateFailed, RunStateCanceled, RunStateNeedsAttention:
		return true
	default:
		return false
	}
}

// SupervisedRun mirrors one row in daemon.db's supervised_runs table.
type SupervisedRun struct {
	SessionID                string `json:"sessionId"`
	SessionDB                string `json:"sessionDb"`
	JournalDir               string `json:"journalDir,omitempty"`
	CWD                      string `json:"cwd,omitempty"`
	Source                   string `json:"source"`
	State                    string `json:"state"`
	Reason                   string `json:"reason,omitempty"`
	IncidentSeq              int    `json:"incidentSeq"`
	AcknowledgedIntentsJSON  string `json:"acknowledgedIntentsJson,omitempty"`
	Model                    string `json:"model,omitempty"`
	ThinkingLevel            string `json:"thinkingLevel,omitempty"`
	ActiveExecMode           string `json:"activeExecMode"`
	ActiveSandboxPolicyJSON  string `json:"activeSandboxPolicyJson,omitempty"`
	ActiveSandboxImageRef    string `json:"activeSandboxImageRef,omitempty"`
	PendingExecMode          string `json:"pendingExecMode,omitempty"`
	PendingSandboxPolicyJSON string `json:"pendingSandboxPolicyJson,omitempty"`
	PendingSandboxImageRef   string `json:"pendingSandboxImageRef,omitempty"`
	PolicySnapshotVersion    int    `json:"policySnapshotVersion,omitempty"`
	ActivePolicyJSON         string `json:"activePolicyJson,omitempty"`
	PendingPolicyJSON        string `json:"pendingPolicyJson,omitempty"`
	BaseTurnKey              string `json:"baseTurnKey,omitempty"`
	ActiveAttemptKey         string `json:"activeAttemptKey,omitempty"`
	AttemptCount             int    `json:"attemptCount"`
	NextRetryAt              string `json:"nextRetryAt,omitempty"`
	EphemeralMCPBound        bool   `json:"ephemeralMcpBound"`
	LastError                string `json:"lastError,omitempty"`
	CreatedAt                string `json:"createdAt"`
	UpdatedAt                string `json:"updatedAt"`
}

// AcknowledgedIntentSet decodes acknowledged_intents_json into a lookup map.
func (r SupervisedRun) AcknowledgedIntentSet() map[string]bool {
	out := make(map[string]bool)
	raw := strings.TrimSpace(r.AcknowledgedIntentsJSON)
	if raw == "" || raw == "[]" {
		return out
	}
	var ids []string
	if err := json.Unmarshal([]byte(raw), &ids); err == nil {
		for _, id := range ids {
			if id = strings.TrimSpace(id); id != "" {
				out[id] = true
			}
		}
	}
	return out
}

// ScheduledJob mirrors one row in daemon.db's scheduled_jobs table.
type ScheduledJob struct {
	ID           string `json:"id"`
	Name         string `json:"name,omitempty"`
	Schedule     string `json:"schedule"`
	CWD          string `json:"cwd"`
	Prompt       string `json:"prompt"`
	ExecMode     string `json:"execMode"`
	SandboxImage string `json:"sandboxImage,omitempty"`
	Model        string `json:"model,omitempty"`
	Enabled      bool   `json:"enabled"`
	NextRunAt    string `json:"nextRunAt"`
	LastRunAt    string `json:"lastRunAt,omitempty"`
	CreatedAt    string `json:"createdAt"`
	UpdatedAt    string `json:"updatedAt"`
}

// QueueEvent mirrors one row in daemon.db's event_queue table.
type QueueEvent struct {
	ID               string `json:"id"`
	JobID            string `json:"jobId,omitempty"`
	CWD              string `json:"cwd"`
	Prompt           string `json:"prompt"`
	ExecMode         string `json:"execMode"`
	SandboxImage     string `json:"sandboxImage,omitempty"`
	Model            string `json:"model,omitempty"`
	Status           string `json:"status"`
	SessionID        string `json:"sessionId,omitempty"`
	SessionDB        string `json:"sessionDb,omitempty"`
	JournalDir       string `json:"journalDir,omitempty"`
	ActiveAttemptKey string `json:"activeAttemptKey,omitempty"`
	ResultSummary    string `json:"resultSummary,omitempty"`
	Error            string `json:"error,omitempty"`
	CreatedAt        string `json:"createdAt"`
	UpdatedAt        string `json:"updatedAt"`
	SettledAt        string `json:"settledAt,omitempty"`
}

// OutboxNotification mirrors one row in daemon.db's outbox_notifications table.
type OutboxNotification struct {
	StableInboxID string `json:"stableInboxId"`
	Kind          string `json:"kind"`
	SessionID     string `json:"sessionId"`
	Reason        string `json:"reason"`
	IncidentSeq   int    `json:"incidentSeq"`
	Scope         string `json:"scope,omitempty"`
	Title         string `json:"title"`
	Body          string `json:"body"`
	PayloadJSON   string `json:"payloadJson,omitempty"`
	CreatedAt     string `json:"createdAt"`
	DeliveredAt   string `json:"deliveredAt,omitempty"`
}

// DaemonEvent mirrors one row in daemon.db's daemon_events table.
type DaemonEvent struct {
	ID        int64  `json:"id"`
	At        string `json:"at"`
	Component string `json:"component"`
	Kind      string `json:"kind"`
	SessionID string `json:"sessionId,omitempty"`
	Message   string `json:"message"`
	Error     string `json:"error,omitempty"`
	MetaJSON  string `json:"metaJson,omitempty"`
}

// StableInboxID builds the deterministic outbox/inbox idempotency key.
func StableInboxID(kind, sessionID, reason string, incidentSeq int) string {
	return fmt.Sprintf("daemon:%s:%s:%s:%d", kind, sessionID, reason, incidentSeq)
}

// Store owns the SQLite WAL daemon.db state for durad.
type Store struct {
	mu   sync.Mutex
	path string
	db   *sql.DB
}

// OpenStore opens or creates <path> (daemon.db) with WAL mode and 0600 permissions.
func OpenStore(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("daemon: daemon.db path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o700); err != nil {
		return nil, err
	}
	// Ensure 0600 file permissions if creating fresh.
	f, err := os.OpenFile(abs, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	_ = os.Chmod(abs, 0o600)

	sqlitePath := filepath.ToSlash(abs)
	if !strings.HasPrefix(sqlitePath, "/") {
		sqlitePath = "/" + sqlitePath
	}
	dsn := url.URL{Scheme: "file", Path: sqlitePath}
	q := dsn.Query()
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(FULL)")
	dsn.RawQuery = q.Encode()

	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.Exec(daemonSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("daemon: initialize schema: %w", err)
	}
	if err := migrateSupervisedRunsPolicyColumns(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("daemon: migrate supervised_runs policy columns: %w", err)
	}
	return &Store{path: abs, db: db}, nil
}

func migrateSupervisedRunsPolicyColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(supervised_runs)`)
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var (
			cid        int
			name, ctyp string
			notNull    int
			dflt       sql.NullString
			pk         int
		)
		if err := rows.Scan(&cid, &name, &ctyp, &notNull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return err
		}
		existing[name] = true
	}
	if err := rows.Close(); err != nil {
		return err
	}
	alters := []struct {
		col string
		ddl string
	}{
		{"policy_snapshot_version", `ALTER TABLE supervised_runs ADD COLUMN policy_snapshot_version INTEGER NOT NULL DEFAULT 0`},
		{"active_policy_json", `ALTER TABLE supervised_runs ADD COLUMN active_policy_json TEXT NOT NULL DEFAULT ''`},
		{"pending_policy_json", `ALTER TABLE supervised_runs ADD COLUMN pending_policy_json TEXT NOT NULL DEFAULT ''`},
	}
	for _, a := range alters {
		if existing[a.col] {
			continue
		}
		if _, err := db.Exec(a.ddl); err != nil {
			return err
		}
	}
	return nil
}

// Close closes the underlying SQLite handle.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// Path returns the canonical path of daemon.db.
func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

const supervisedRunCols = `
	session_id, session_db, journal_dir, cwd, source, state, reason,
	incident_seq, acknowledged_intents_json, model, thinking_level,
	active_exec_mode, active_sandbox_policy_json, active_sandbox_image_ref,
	pending_exec_mode, pending_sandbox_policy_json, pending_sandbox_image_ref,
	policy_snapshot_version, active_policy_json, pending_policy_json,
	base_turn_key, active_attempt_key, attempt_count, next_retry_at,
	ephemeral_mcp_bound, last_error, created_at, updated_at`

func scanSupervisedRun(row interface{ Scan(...any) error }) (SupervisedRun, error) {
	var r SupervisedRun
	var eph int
	err := row.Scan(
		&r.SessionID, &r.SessionDB, &r.JournalDir, &r.CWD, &r.Source, &r.State, &r.Reason,
		&r.IncidentSeq, &r.AcknowledgedIntentsJSON, &r.Model, &r.ThinkingLevel,
		&r.ActiveExecMode, &r.ActiveSandboxPolicyJSON, &r.ActiveSandboxImageRef,
		&r.PendingExecMode, &r.PendingSandboxPolicyJSON, &r.PendingSandboxImageRef,
		&r.PolicySnapshotVersion, &r.ActivePolicyJSON, &r.PendingPolicyJSON,
		&r.BaseTurnKey, &r.ActiveAttemptKey, &r.AttemptCount, &r.NextRetryAt,
		&eph, &r.LastError, &r.CreatedAt, &r.UpdatedAt,
	)
	r.EphemeralMCPBound = eph != 0
	return r, err
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func formatTS(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// UpsertSupervisedRun inserts or updates a supervised_runs row.
func (s *Store) UpsertSupervisedRun(ctx context.Context, r SupervisedRun) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	if r.CreatedAt == "" {
		r.CreatedAt = now
	}
	r.UpdatedAt = now
	if r.AcknowledgedIntentsJSON == "" {
		r.AcknowledgedIntentsJSON = "[]"
	}
	if r.ActiveExecMode == "" {
		r.ActiveExecMode = "host"
	}
	if r.Source == "" {
		r.Source = "acp"
	}
	if r.State == "" {
		r.State = RunStateIdle
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO supervised_runs (
			session_id, session_db, journal_dir, cwd, source, state, reason,
			incident_seq, acknowledged_intents_json, model, thinking_level,
			active_exec_mode, active_sandbox_policy_json, active_sandbox_image_ref,
			pending_exec_mode, pending_sandbox_policy_json, pending_sandbox_image_ref,
			policy_snapshot_version, active_policy_json, pending_policy_json,
			base_turn_key, active_attempt_key, attempt_count, next_retry_at,
			ephemeral_mcp_bound, last_error, created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(session_id) DO UPDATE SET
			session_db = excluded.session_db,
			journal_dir = excluded.journal_dir,
			cwd = excluded.cwd,
			source = excluded.source,
			state = excluded.state,
			reason = excluded.reason,
			model = CASE WHEN excluded.model <> '' THEN excluded.model ELSE supervised_runs.model END,
			thinking_level = CASE WHEN excluded.thinking_level <> '' THEN excluded.thinking_level ELSE supervised_runs.thinking_level END,
			active_exec_mode = excluded.active_exec_mode,
			active_sandbox_policy_json = excluded.active_sandbox_policy_json,
			active_sandbox_image_ref = excluded.active_sandbox_image_ref,
			pending_exec_mode = excluded.pending_exec_mode,
			pending_sandbox_policy_json = excluded.pending_sandbox_policy_json,
			pending_sandbox_image_ref = excluded.pending_sandbox_image_ref,
			policy_snapshot_version = excluded.policy_snapshot_version,
			active_policy_json = excluded.active_policy_json,
			pending_policy_json = excluded.pending_policy_json,
			base_turn_key = excluded.base_turn_key,
			active_attempt_key = excluded.active_attempt_key,
			attempt_count = excluded.attempt_count,
			next_retry_at = excluded.next_retry_at,
			ephemeral_mcp_bound = excluded.ephemeral_mcp_bound,
			last_error = excluded.last_error,
			updated_at = excluded.updated_at`,
		r.SessionID, r.SessionDB, r.JournalDir, r.CWD, r.Source, r.State, r.Reason,
		r.IncidentSeq, r.AcknowledgedIntentsJSON, r.Model, r.ThinkingLevel,
		r.ActiveExecMode, r.ActiveSandboxPolicyJSON, r.ActiveSandboxImageRef,
		r.PendingExecMode, r.PendingSandboxPolicyJSON, r.PendingSandboxImageRef,
		r.PolicySnapshotVersion, r.ActivePolicyJSON, r.PendingPolicyJSON,
		r.BaseTurnKey, r.ActiveAttemptKey, r.AttemptCount, r.NextRetryAt,
		boolToInt(r.EphemeralMCPBound), r.LastError, r.CreatedAt, r.UpdatedAt,
	)
	return err
}

// GetSupervisedRun fetches one supervised run by session_id.
func (s *Store) GetSupervisedRun(ctx context.Context, sessionID string) (SupervisedRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := scanSupervisedRun(s.db.QueryRowContext(ctx, `SELECT `+supervisedRunCols+` FROM supervised_runs WHERE session_id = ?`, sessionID))
	if errors.Is(err, sql.ErrNoRows) {
		return SupervisedRun{}, false, nil
	}
	if err != nil {
		return SupervisedRun{}, false, err
	}
	return r, true, nil
}

// GetSupervisedRunByDB fetches one supervised run by session_db (or session_id fallback).
func (s *Store) GetSupervisedRunByDB(ctx context.Context, sessionDBOrID string) (SupervisedRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	target := strings.TrimSpace(sessionDBOrID)
	abs, _ := filepath.Abs(target)
	r, err := scanSupervisedRun(s.db.QueryRowContext(ctx,
		`SELECT `+supervisedRunCols+` FROM supervised_runs WHERE session_db = ? OR session_db = ? OR session_id = ? LIMIT 1`,
		target, abs, target))
	if errors.Is(err, sql.ErrNoRows) {
		return SupervisedRun{}, false, nil
	}
	if err != nil {
		return SupervisedRun{}, false, err
	}
	return r, true, nil
}

// ListSupervisedRuns lists supervised runs optionally filtered by states.
func (s *Store) ListSupervisedRuns(ctx context.Context, states ...string) ([]SupervisedRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	query := `SELECT ` + supervisedRunCols + ` FROM supervised_runs`
	var args []any
	if len(states) > 0 {
		placeholders := make([]string, len(states))
		for i, st := range states {
			placeholders[i] = "?"
			args = append(args, st)
		}
		query += ` WHERE state IN (` + strings.Join(placeholders, ",") + `)`
	}
	query += ` ORDER BY updated_at DESC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []SupervisedRun
	for rows.Next() {
		r, err := scanSupervisedRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteSupervisedRun removes a supervised_runs record (used when deleting a session).
func (s *Store) DeleteSupervisedRun(ctx context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM supervised_runs WHERE session_id = ?`, sessionID)
	return err
}

// BeginModeSwitchPending writes pending_* columns without touching active_*.
func (s *Store) BeginModeSwitchPending(ctx context.Context, sessionID, mode, policyJSON, imageRef string) error {
	return s.BeginModeSwitchPendingWithPolicy(ctx, sessionID, mode, policyJSON, imageRef, "")
}

// BeginModeSwitchPendingWithPolicy writes pending_* columns including the
// versioned effective policy snapshot JSON without touching active_*.
func (s *Store) BeginModeSwitchPendingWithPolicy(ctx context.Context, sessionID, mode, sandboxPolicyJSON, imageRef, pendingPolicyJSON string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET pending_exec_mode = ?, pending_sandbox_policy_json = ?, pending_sandbox_image_ref = ?, pending_policy_json = ?, updated_at = ?
		WHERE session_id = ?`,
		mode, sandboxPolicyJSON, imageRef, pendingPolicyJSON, formatTS(time.Now()), sessionID,
	)
	return err
}

// CommitModeSwitchPending promotes pending_* into active_* and clears pending_*.
func (s *Store) CommitModeSwitchPending(ctx context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET active_exec_mode = CASE WHEN pending_exec_mode <> '' THEN pending_exec_mode ELSE active_exec_mode END,
		    active_sandbox_policy_json = CASE WHEN pending_exec_mode <> '' THEN pending_sandbox_policy_json ELSE active_sandbox_policy_json END,
		    active_sandbox_image_ref = CASE WHEN pending_exec_mode <> '' THEN pending_sandbox_image_ref ELSE active_sandbox_image_ref END,
		    active_policy_json = CASE WHEN pending_policy_json <> '' THEN pending_policy_json ELSE active_policy_json END,
		    policy_snapshot_version = CASE WHEN pending_policy_json <> '' THEN 1 ELSE policy_snapshot_version END,
		    pending_exec_mode = '',
		    pending_sandbox_policy_json = '',
		    pending_sandbox_image_ref = '',
		    pending_policy_json = '',
		    updated_at = ?
		WHERE session_id = ?`,
		formatTS(time.Now()), sessionID,
	)
	return err
}

// RollbackModeSwitchPending clears pending_* while leaving active_* untouched.
func (s *Store) RollbackModeSwitchPending(ctx context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET pending_exec_mode = '', pending_sandbox_policy_json = '', pending_sandbox_image_ref = '', pending_policy_json = '', updated_at = ?
		WHERE session_id = ?`,
		formatTS(time.Now()), sessionID,
	)
	return err
}

// UpdateModelMirror refreshes the mirrored model/thinking_level from the authoritative session DB.
func (s *Store) UpdateModelMirror(ctx context.Context, sessionID, model, thinking string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs SET model = ?, thinking_level = ?, updated_at = ? WHERE session_id = ?`,
		model, thinking, formatTS(time.Now()), sessionID,
	)
	return err
}

// MarkTurnActive updates a supervised run when a turn or retry attempt starts.
func (s *Store) MarkTurnActive(ctx context.Context, sessionID, baseTurnKey, activeAttemptKey string, ephemeralMCP bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = '', base_turn_key = ?, active_attempt_key = ?,
		    next_retry_at = '', last_error = '', ephemeral_mcp_bound = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateActive, baseTurnKey, activeAttemptKey, boolToInt(ephemeralMCP), formatTS(time.Now()), sessionID,
	)
	return err
}

// TransitionBackoff moves a supervised run into retryable backoff state.
func (s *Store) TransitionBackoff(ctx context.Context, sessionID, reason, errMsg string, attemptCount int, nextRetryAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, attempt_count = ?, next_retry_at = ?, last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateBackoff, reason, attemptCount, formatTS(nextRetryAt), errMsg, formatTS(time.Now()), sessionID,
	)
	return err
}

// TransitionTerminal moves a supervised run to a terminal state (completed/failed/canceled/idle).
func (s *Store) TransitionTerminal(ctx context.Context, sessionID, state, reason, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, next_retry_at = '', last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		state, reason, errMsg, formatTS(time.Now()), sessionID,
	)
	return err
}

// TransitionNeedsAttentionWithOutbox atomically increments incident_seq, sets
// state = 'needs_attention', and inserts the corresponding outbox notification
// in the SAME SQLite transaction. If the run is already in needs_attention with
// the same reason, it is idempotent and does not bump incident_seq again.
func (s *Store) TransitionNeedsAttentionWithOutbox(
	ctx context.Context,
	sessionID, kind, reason, title, body, scope string,
	payload map[string]any,
	lastErr string,
) (stableID string, created bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = tx.Rollback() }()

	var curState, curReason string
	var incidentSeq int
	if err := tx.QueryRowContext(ctx,
		`SELECT state, reason, incident_seq FROM supervised_runs WHERE session_id = ?`, sessionID,
	).Scan(&curState, &curReason, &incidentSeq); err != nil {
		return "", false, err
	}
	now := formatTS(time.Now())
	if curState == RunStateNeedsAttention && curReason == reason && incidentSeq > 0 {
		stableID = StableInboxID(kind, sessionID, reason, incidentSeq)
		if _, err := tx.ExecContext(ctx, `UPDATE supervised_runs SET last_error = ?, updated_at = ? WHERE session_id = ?`, lastErr, now, sessionID); err != nil {
			return "", false, err
		}
		return stableID, false, tx.Commit()
	}

	nextSeq := incidentSeq + 1
	stableID = StableInboxID(kind, sessionID, reason, nextSeq)
	if _, err := tx.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, incident_seq = ?, next_retry_at = '', last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateNeedsAttention, reason, nextSeq, lastErr, now, sessionID,
	); err != nil {
		return "", false, err
	}

	payloadBytes, _ := json.Marshal(payload)
	if len(payloadBytes) == 0 {
		payloadBytes = []byte("{}")
	}
	if strings.TrimSpace(title) == "" {
		title = fmt.Sprintf("Dura session %s needs attention (%s)", sessionID, reason)
	}
	res, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO outbox_notifications (
			stable_inbox_id, kind, session_id, reason, incident_seq, scope, title, body, payload_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stableID, kind, sessionID, reason, nextSeq, scope, title, body, string(payloadBytes), now,
	)
	if err != nil {
		return "", false, err
	}
	affected, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return "", false, err
	}
	return stableID, affected > 0, nil
}

// ApproveRun updates acknowledged_intents_json and transitions a needs_attention
// run back into active/backoff for recovery.
func (s *Store) ApproveRun(ctx context.Context, sessionID, action string, intentIDs []string) (SupervisedRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SupervisedRun{}, err
	}
	defer func() { _ = tx.Rollback() }()

	run, err := scanSupervisedRun(tx.QueryRowContext(ctx, `SELECT `+supervisedRunCols+` FROM supervised_runs WHERE session_id = ?`, sessionID))
	if err != nil {
		return SupervisedRun{}, err
	}
	ack := run.AcknowledgedIntentSet()
	for _, id := range intentIDs {
		if id = strings.TrimSpace(id); id != "" {
			ack[id] = true
		}
	}
	sorted := make([]string, 0, len(ack))
	for id := range ack {
		sorted = append(sorted, id)
	}
	slices.Sort(sorted)
	ackBytes, err := json.Marshal(sorted)
	if err != nil {
		return SupervisedRun{}, err
	}

	now := formatTS(time.Now())
	nextState := RunStateActive
	nextRetry := ""
	attemptCount := run.AttemptCount
	if action == "retry" {
		nextState = RunStateBackoff
		if attemptCount == 0 {
			attemptCount = 1
		}
		nextRetry = now
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = '', acknowledged_intents_json = ?, attempt_count = ?, next_retry_at = ?, last_error = '', updated_at = ?
		WHERE session_id = ?`,
		nextState, string(ackBytes), attemptCount, nextRetry, now, sessionID,
	); err != nil {
		return SupervisedRun{}, err
	}
	updated, err := scanSupervisedRun(tx.QueryRowContext(ctx, `SELECT `+supervisedRunCols+` FROM supervised_runs WHERE session_id = ?`, sessionID))
	if err != nil {
		return SupervisedRun{}, err
	}
	if err := tx.Commit(); err != nil {
		return SupervisedRun{}, err
	}
	return updated, nil
}

// AddScheduledJob creates or replaces a scheduled job.
func (s *Store) AddScheduledJob(ctx context.Context, job ScheduledJob) (ScheduledJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	if job.ExecMode == "" {
		job.ExecMode = "sandbox"
	}
	if job.CreatedAt == "" {
		job.CreatedAt = formatTS(now)
	}
	job.UpdatedAt = formatTS(now)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO scheduled_jobs (
			id, name, schedule, cwd, prompt, exec_mode, sandbox_image, model, enabled, next_run_at, last_run_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			schedule = excluded.schedule,
			cwd = excluded.cwd,
			prompt = excluded.prompt,
			exec_mode = excluded.exec_mode,
			sandbox_image = excluded.sandbox_image,
			model = excluded.model,
			enabled = excluded.enabled,
			next_run_at = excluded.next_run_at,
			updated_at = excluded.updated_at`,
		job.ID, job.Name, job.Schedule, job.CWD, job.Prompt, job.ExecMode, job.SandboxImage,
		job.Model, boolToInt(job.Enabled), job.NextRunAt, job.LastRunAt, job.CreatedAt, job.UpdatedAt,
	)
	return job, err
}

// ListScheduledJobs returns all configured scheduled jobs.
func (s *Store) ListScheduledJobs(ctx context.Context) ([]ScheduledJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, schedule, cwd, prompt, exec_mode, sandbox_image, model, enabled, next_run_at, last_run_at, created_at, updated_at
		FROM scheduled_jobs ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ScheduledJob
	for rows.Next() {
		var j ScheduledJob
		var en int
		if err := rows.Scan(&j.ID, &j.Name, &j.Schedule, &j.CWD, &j.Prompt, &j.ExecMode, &j.SandboxImage, &j.Model, &en, &j.NextRunAt, &j.LastRunAt, &j.CreatedAt, &j.UpdatedAt); err != nil {
			return nil, err
		}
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
	return n > 0, nil
}

// AdvanceDueJobs atomically advances due scheduled_jobs.next_run_at and inserts
// deterministic event_queue entries via INSERT OR IGNORE in a SINGLE transaction.
func (s *Store) AdvanceDueJobs(ctx context.Context, now time.Time, computeNext func(schedule string, from time.Time) (time.Time, error)) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	nowStr := formatTS(now)
	rows, err := tx.QueryContext(ctx, `
		SELECT id, name, schedule, cwd, prompt, exec_mode, sandbox_image, model, next_run_at
		FROM scheduled_jobs
		WHERE enabled != 0 AND next_run_at <= ?
		ORDER BY next_run_at ASC`, nowStr)
	if err != nil {
		return 0, err
	}
	type dueJob struct {
		id, name, schedule, cwd, prompt, execMode, sandboxImage, model, nextRunAt string
	}
	var due []dueJob
	for rows.Next() {
		var d dueJob
		if err := rows.Scan(&d.id, &d.name, &d.schedule, &d.cwd, &d.prompt, &d.execMode, &d.sandboxImage, &d.model, &d.nextRunAt); err != nil {
			_ = rows.Close()
			return 0, err
		}
		due = append(due, d)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}

	inserted := 0
	for _, j := range due {
		execMode := strings.TrimSpace(j.execMode)
		if execMode == "" {
			execMode = "sandbox"
		}
		eventID := fmt.Sprintf("job:%s:%s", j.id, j.nextRunAt)
		res, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_queue (
				id, job_id, cwd, prompt, exec_mode, sandbox_image, model, status, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			eventID, j.id, j.cwd, j.prompt, execMode, j.sandboxImage, j.model, QueueStatusQueued, nowStr, nowStr,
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
	return inserted, tx.Commit()
}

// EnqueueEvent idempotently inserts one event into event_queue (default exec_mode = sandbox).
func (s *Store) EnqueueEvent(ctx context.Context, ev QueueEvent) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	if strings.TrimSpace(ev.ExecMode) == "" {
		ev.ExecMode = "sandbox"
	}
	if ev.CreatedAt == "" {
		ev.CreatedAt = now
	}
	ev.UpdatedAt = now
	res, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO event_queue (
			id, job_id, cwd, prompt, exec_mode, sandbox_image, model, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.ID, ev.JobID, ev.CWD, ev.Prompt, ev.ExecMode, ev.SandboxImage, ev.Model, QueueStatusQueued, ev.CreatedAt, ev.UpdatedAt,
	)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

const queueEventCols = `
	id, job_id, cwd, prompt, exec_mode, sandbox_image, model, status,
	session_id, session_db, journal_dir, active_attempt_key, result_summary, error,
	created_at, updated_at, settled_at`

func scanQueueEvent(row interface{ Scan(...any) error }) (QueueEvent, error) {
	var e QueueEvent
	err := row.Scan(
		&e.ID, &e.JobID, &e.CWD, &e.Prompt, &e.ExecMode, &e.SandboxImage, &e.Model, &e.Status,
		&e.SessionID, &e.SessionDB, &e.JournalDir, &e.ActiveAttemptKey, &e.ResultSummary, &e.Error,
		&e.CreatedAt, &e.UpdatedAt, &e.SettledAt,
	)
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
		ORDER BY q.created_at ASC, q.id ASC
		LIMIT 1`, QueueStatusQueued, QueueStatusRunning)
	ev, err := scanQueueEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return QueueEvent{}, false, nil
	}
	if err != nil {
		return QueueEvent{}, false, err
	}
	sessionID, sessionDB, journalDir := derivePaths(ev.ID, ev.CWD)
	execMode := strings.TrimSpace(ev.ExecMode)
	if execMode == "" {
		execMode = "sandbox"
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
	return out, rows.Err()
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
	return n > 0, nil
}

// ListUndeliveredOutbox returns all pending outbox notifications oldest first.
func (s *Store) ListUndeliveredOutbox(ctx context.Context) ([]OutboxNotification, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT stable_inbox_id, kind, session_id, reason, incident_seq, scope, title, body, payload_json, created_at, delivered_at
		FROM outbox_notifications
		WHERE delivered_at = ''
		ORDER BY created_at ASC, stable_inbox_id ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []OutboxNotification
	for rows.Next() {
		var n OutboxNotification
		if err := rows.Scan(&n.StableInboxID, &n.Kind, &n.SessionID, &n.Reason, &n.IncidentSeq, &n.Scope, &n.Title, &n.Body, &n.PayloadJSON, &n.CreatedAt, &n.DeliveredAt); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// MarkOutboxDelivered backfills delivered_at for an outbox notification.
func (s *Store) MarkOutboxDelivered(ctx context.Context, stableInboxID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE outbox_notifications SET delivered_at = ? WHERE stable_inbox_id = ? AND delivered_at = ''`,
		formatTS(time.Now()), stableInboxID,
	)
	return err
}

// CountUndeliveredOutbox returns the number of pending outbox notifications.
func (s *Store) CountUndeliveredOutbox(ctx context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_notifications WHERE delivered_at = ''`).Scan(&n)
	return n, err
}

// RecordEvent appends a structured operational event into daemon_events.
func (s *Store) RecordEvent(ctx context.Context, component, kind, sessionID, message, errMsg string, meta map[string]any) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	metaJSON := "{}"
	if len(meta) > 0 {
		if b, err := json.Marshal(meta); err == nil {
			metaJSON = string(b)
		}
	}
	_, _ = s.db.ExecContext(ctx, `
		INSERT INTO daemon_events (at, component, kind, session_id, message, error, meta_json)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		formatTS(time.Now()), component, kind, sessionID, message, errMsg, metaJSON,
	)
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
