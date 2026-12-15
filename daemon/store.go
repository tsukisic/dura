package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/internal/policy"
	_ "modernc.org/sqlite"
)

const supervisedRunsTableColumnsDDL = `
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
	approval_mode TEXT NOT NULL DEFAULT 'auto' CHECK (approval_mode IN ('auto', 'external', 'ask')),
	active_exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
	active_sandbox_policy_json TEXT NOT NULL DEFAULT '',
	pending_exec_mode TEXT NOT NULL DEFAULT '',
	pending_sandbox_policy_json TEXT NOT NULL DEFAULT '',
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
`

const daemonSchema = `
CREATE TABLE IF NOT EXISTS supervised_runs (` + supervisedRunsTableColumnsDDL + `);

CREATE TABLE IF NOT EXISTS background_processes (
	id TEXT PRIMARY KEY,
	root_id TEXT NOT NULL,
	owner_id TEXT NOT NULL,
	work_dir TEXT NOT NULL,
	sandbox TEXT NOT NULL,
	network INTEGER NOT NULL,
	command TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('running', 'lost_on_daemon_restart')),
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT '',
	schedule TEXT NOT NULL,
	cwd TEXT NOT NULL,
	prompt TEXT NOT NULL,
	exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
	model TEXT NOT NULL DEFAULT '',
	policy_json TEXT NOT NULL DEFAULT '',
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
	exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
	model TEXT NOT NULL DEFAULT '',
	policy_json TEXT NOT NULL DEFAULT '',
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
	RunStateIdle    = "idle"
	RunStateActive  = "active"
	RunStateBackoff = "backoff"
	// RunStateParked is a non-terminal state: the session's generation waits
	// on a durable checkpoint until its deadline or an explicit signal.
	RunStateParked         = "parked"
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
	ApprovalMode             string `json:"approvalMode,omitempty"`
	ActiveExecMode           string `json:"activeExecMode"`
	ActiveSandboxPolicyJSON  string `json:"activeSandboxPolicyJson,omitempty"`
	PendingExecMode          string `json:"pendingExecMode,omitempty"`
	PendingSandboxPolicyJSON string `json:"pendingSandboxPolicyJson,omitempty"`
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
	ID         string `json:"id"`
	Name       string `json:"name,omitempty"`
	Schedule   string `json:"schedule"`
	CWD        string `json:"cwd"`
	Prompt     string `json:"prompt"`
	ExecMode   string `json:"execMode"`
	Model      string `json:"model,omitempty"`
	PolicyJSON string `json:"policyJson,omitempty"`
	Enabled    bool   `json:"enabled"`
	NextRunAt  string `json:"nextRunAt"`
	LastRunAt  string `json:"lastRunAt,omitempty"`
	CreatedAt  string `json:"createdAt"`
	UpdatedAt  string `json:"updatedAt"`
}

// QueueEvent mirrors one row in daemon.db's event_queue table.
type QueueEvent struct {
	ID               string `json:"id"`
	JobID            string `json:"jobId,omitempty"`
	CWD              string `json:"cwd"`
	Prompt           string `json:"prompt"`
	ExecMode         string `json:"execMode"`
	Model            string `json:"model,omitempty"`
	PolicyJSON       string `json:"policyJson,omitempty"`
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

// Store owns the SQLite WAL daemon.db state for durad.
type Store struct {
	mu   sync.Mutex
	path string
	db   *sql.DB
}

// OpenStore opens or creates <path> (daemon.db) with WAL mode and 0600 permissions.
func OpenStore(ctx context.Context, path string) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	if err := errors.Join(f.Close(), os.Chmod(abs, 0o600)); err != nil {
		return nil, err
	}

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

	if _, err := db.ExecContext(ctx, daemonSchema); err != nil {
		return nil, errors.Join(fmt.Errorf("daemon: initialize schema: %w", err), db.Close())
	}
	if err := migrateDaemonPolicyColumns(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("daemon: migrate policy columns: %w", err), db.Close())
	}
	return &Store{path: abs, db: db}, nil
}

type columnMigration struct {
	col string
	ddl string
}

func migrateTableColumns(ctx context.Context, db *sql.DB, table string, alters []columnMigration) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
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
			return errors.Join(err, rows.Close())
		}
		switch name {
		case "active_sandbox_image_ref", "pending_sandbox_image_ref", "sandbox_image":
			return errors.Join(fmt.Errorf("daemon.db table %s contains retired column %q; use a new daemon.db", table, name), rows.Close())
		}
		existing[name] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, a := range alters {
		if existing[a.col] {
			continue
		}
		if _, err := db.ExecContext(ctx, a.ddl); err != nil {
			return err
		}
	}
	return nil
}

func migrateDaemonPolicyColumns(ctx context.Context, db *sql.DB) error {
	if err := migrateTableColumns(ctx, db, "supervised_runs", []columnMigration{
		{"approval_mode", `ALTER TABLE supervised_runs ADD COLUMN approval_mode TEXT NOT NULL DEFAULT 'auto' CHECK (approval_mode IN ('auto', 'external', 'ask'))`},
		{"policy_snapshot_version", `ALTER TABLE supervised_runs ADD COLUMN policy_snapshot_version INTEGER NOT NULL DEFAULT 0`},
		{"active_policy_json", `ALTER TABLE supervised_runs ADD COLUMN active_policy_json TEXT NOT NULL DEFAULT ''`},
		{"pending_policy_json", `ALTER TABLE supervised_runs ADD COLUMN pending_policy_json TEXT NOT NULL DEFAULT ''`},
	}); err != nil {
		return err
	}
	if err := ensureSupervisedRunsApprovalCheck(ctx, db); err != nil {
		return err
	}
	if err := migrateTableColumns(ctx, db, "scheduled_jobs", []columnMigration{
		{"policy_json", `ALTER TABLE scheduled_jobs ADD COLUMN policy_json TEXT NOT NULL DEFAULT ''`},
	}); err != nil {
		return err
	}
	return migrateTableColumns(ctx, db, "event_queue", []columnMigration{
		{"policy_json", `ALTER TABLE event_queue ADD COLUMN policy_json TEXT NOT NULL DEFAULT ''`},
	})
}

// ensureSupervisedRunsApprovalCheck losslessly rebuilds legacy supervised_runs
// tables whose CHECK constraint only permitted ('auto', 'ask') so that
// 'external' can be stored without breaking databases whose physical column
// order shifted via historical ALTER TABLE ADD COLUMN statements.
func ensureSupervisedRunsApprovalCheck(ctx context.Context, db *sql.DB) error {
	var tableSQL string
	if err := db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'supervised_runs'`).Scan(&tableSQL); err != nil {
		return fmt.Errorf("read supervised_runs schema: %w", err)
	}
	if strings.Contains(tableSQL, "'external'") {
		return nil
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite connection for approval_mode migration: %w", err)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil {
			slog.Warn("daemon: close migration sqlite conn", "error", closeErr)
		}
	}()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("begin supervised_runs migration: %w", err)
	}
	rollback := func(cause error) error {
		if _, rbErr := conn.ExecContext(context.WithoutCancel(ctx), `ROLLBACK`); rbErr != nil {
			return errors.Join(cause, fmt.Errorf("rollback supervised_runs migration: %w", rbErr))
		}
		return cause
	}

	// Re-check schema under the write lock in case a concurrent process
	// completed the migration before this connection acquired BEGIN IMMEDIATE.
	if err := conn.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'supervised_runs'`).Scan(&tableSQL); err != nil {
		return rollback(fmt.Errorf("re-read supervised_runs schema: %w", err))
	}
	if strings.Contains(tableSQL, "'external'") {
		if _, err := conn.ExecContext(ctx, `ROLLBACK`); err != nil {
			return fmt.Errorf("release no-op supervised_runs migration lock: %w", err)
		}
		return nil
	}

	if _, err := conn.ExecContext(ctx, `DROP TABLE IF EXISTS supervised_runs_v2`); err != nil {
		return rollback(fmt.Errorf("drop stale supervised_runs_v2: %w", err))
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE supervised_runs_v2 (`+supervisedRunsTableColumnsDDL+`)`); err != nil {
		return rollback(fmt.Errorf("create supervised_runs_v2: %w", err))
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO supervised_runs_v2 (`+supervisedRunCols+`) SELECT `+supervisedRunCols+` FROM supervised_runs`); err != nil {
		return rollback(fmt.Errorf("copy supervised_runs rows: %w", err))
	}
	if _, err := conn.ExecContext(ctx, `DROP TABLE supervised_runs`); err != nil {
		return rollback(fmt.Errorf("drop legacy supervised_runs: %w", err))
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE supervised_runs_v2 RENAME TO supervised_runs`); err != nil {
		return rollback(fmt.Errorf("rename supervised_runs_v2: %w", err))
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return rollback(fmt.Errorf("commit supervised_runs migration: %w", err))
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
	incident_seq, acknowledged_intents_json, model, thinking_level, approval_mode,
	active_exec_mode, active_sandbox_policy_json,
	pending_exec_mode, pending_sandbox_policy_json,
	policy_snapshot_version, active_policy_json, pending_policy_json,
	base_turn_key, active_attempt_key, attempt_count, next_retry_at,
	ephemeral_mcp_bound, last_error, created_at, updated_at`

func scanSupervisedRun(row interface{ Scan(...any) error }) (SupervisedRun, error) {
	var r SupervisedRun
	var eph int
	err := row.Scan(
		&r.SessionID, &r.SessionDB, &r.JournalDir, &r.CWD, &r.Source, &r.State, &r.Reason,
		&r.IncidentSeq, &r.AcknowledgedIntentsJSON, &r.Model, &r.ThinkingLevel, &r.ApprovalMode,
		&r.ActiveExecMode, &r.ActiveSandboxPolicyJSON,
		&r.PendingExecMode, &r.PendingSandboxPolicyJSON,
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
		r.ActiveExecMode = string(policy.SandboxWorkspaceWrite)
	}
	if r.Source == "" {
		r.Source = "acp"
	}
	if r.State == "" {
		r.State = RunStateIdle
	}
	explicitApproval := strings.TrimSpace(r.ApprovalMode) != ""
	approvalMode := string(policy.ApprovalAuto)
	if explicitApproval {
		parsed, err := policy.ParseApprovalMode(r.ApprovalMode)
		if err != nil {
			return fmt.Errorf("daemon: invalid approval_mode %q: %w", r.ApprovalMode, err)
		}
		approvalMode = string(parsed)
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO supervised_runs (
			session_id, session_db, journal_dir, cwd, source, state, reason,
			incident_seq, acknowledged_intents_json, model, thinking_level, approval_mode,
			active_exec_mode, active_sandbox_policy_json,
			pending_exec_mode, pending_sandbox_policy_json,
			policy_snapshot_version, active_policy_json, pending_policy_json,
			base_turn_key, active_attempt_key, attempt_count, next_retry_at,
			ephemeral_mcp_bound, last_error, created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(session_id) DO UPDATE SET
			session_db = excluded.session_db,
			journal_dir = excluded.journal_dir,
			cwd = excluded.cwd,
			source = excluded.source,
			state = excluded.state,
			reason = excluded.reason,
			model = CASE WHEN excluded.model <> '' THEN excluded.model ELSE supervised_runs.model END,
			thinking_level = CASE WHEN excluded.thinking_level <> '' THEN excluded.thinking_level ELSE supervised_runs.thinking_level END,
			approval_mode = CASE WHEN ? <> 0 THEN excluded.approval_mode ELSE supervised_runs.approval_mode END,
			active_exec_mode = excluded.active_exec_mode,
			active_sandbox_policy_json = excluded.active_sandbox_policy_json,
			pending_exec_mode = excluded.pending_exec_mode,
			pending_sandbox_policy_json = excluded.pending_sandbox_policy_json,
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
		r.IncidentSeq, r.AcknowledgedIntentsJSON, r.Model, r.ThinkingLevel, approvalMode,
		r.ActiveExecMode, r.ActiveSandboxPolicyJSON,
		r.PendingExecMode, r.PendingSandboxPolicyJSON,
		r.PolicySnapshotVersion, r.ActivePolicyJSON, r.PendingPolicyJSON,
		r.BaseTurnKey, r.ActiveAttemptKey, r.AttemptCount, r.NextRetryAt,
		boolToInt(r.EphemeralMCPBound), r.LastError, r.CreatedAt, r.UpdatedAt,
		boolToInt(explicitApproval),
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

// ListSupervisedRunsForReconcile returns active, parked and backoff runs as
// well as any run (including idle or terminal) that still has an unreconciled
// two-phase pending mode/policy switch.
func (s *Store) ListSupervisedRunsForReconcile(ctx context.Context) ([]SupervisedRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+supervisedRunCols+`
		FROM supervised_runs
		WHERE state IN (?, ?, ?) OR pending_exec_mode <> '' OR pending_policy_json <> ''
		ORDER BY updated_at DESC`,
		RunStateActive, RunStateBackoff, RunStateParked,
	)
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

// BeginModeSwitchPendingWithPolicy writes pending_* columns including the
// versioned effective policy snapshot JSON without touching active_*.
func (s *Store) BeginModeSwitchPendingWithPolicy(ctx context.Context, sessionID, mode, sandboxPolicyJSON, pendingPolicyJSON string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET pending_exec_mode = ?, pending_sandbox_policy_json = ?, pending_policy_json = ?, updated_at = ?
		WHERE session_id = ?`,
		mode, sandboxPolicyJSON, pendingPolicyJSON, formatTS(time.Now()), sessionID,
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
		    active_policy_json = CASE WHEN pending_policy_json <> '' THEN pending_policy_json ELSE active_policy_json END,
		    policy_snapshot_version = CASE WHEN pending_policy_json <> '' THEN ? ELSE policy_snapshot_version END,
		    pending_exec_mode = '',
		    pending_sandbox_policy_json = '',
		    pending_policy_json = '',
		    updated_at = ?
		WHERE session_id = ?`,
		policy.PolicySnapshotVersion, formatTS(time.Now()), sessionID,
	)
	return err
}

// RollbackModeSwitchPending clears pending_* while leaving active_* untouched.
func (s *Store) RollbackModeSwitchPending(ctx context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET pending_exec_mode = '', pending_sandbox_policy_json = '', pending_policy_json = '', updated_at = ?
		WHERE session_id = ?`,
		formatTS(time.Now()), sessionID,
	)
	return err
}

// SetApprovalMode persists a session's explicit policy independently of turn state.
func (s *Store) SetApprovalMode(ctx context.Context, sessionID, mode string) error {
	parsed, err := policy.ParseApprovalMode(mode)
	if err != nil {
		return fmt.Errorf("daemon: unsupported approval mode %q: %w", mode, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.ExecContext(ctx, "UPDATE supervised_runs SET approval_mode = ? WHERE session_id = ?", string(parsed), sessionID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return fmt.Errorf("daemon: no supervised run for approval mode update: %s", sessionID)
	}
	return nil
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
// When baseTurnKey changes to a new turn, attempt_count resets to 0 so prior
// retries or approvals cannot exhaust the next turn's automatic retry budget.
func (s *Store) MarkTurnActive(ctx context.Context, sessionID, baseTurnKey, activeAttemptKey string, ephemeralMCP bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = '', base_turn_key = ?, active_attempt_key = ?,
		    attempt_count = CASE WHEN base_turn_key <> ? THEN 0 ELSE attempt_count END,
		    next_retry_at = '', last_error = '', ephemeral_mcp_bound = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateActive, baseTurnKey, activeAttemptKey, baseTurnKey, boolToInt(ephemeralMCP), formatTS(time.Now()), sessionID,
	)
	return err
}

// TransitionParked records that a run is waiting on a durable checkpoint. It
// is not terminal: the supervisor re-checks it once nextWakeAt passes.
func (s *Store) TransitionParked(ctx context.Context, sessionID, reason string, nextWakeAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, next_retry_at = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateParked, reason, formatTS(nextWakeAt), formatTS(time.Now()), sessionID,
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

// TransitionNeedsAttention atomically increments incident_seq and sets
// state = 'needs_attention' on supervised_runs in a single SQLite transaction.
// If the run is already in needs_attention with the same reason, it is
// idempotent and updates last_error/updated_at without bumping incident_seq again.
func (s *Store) TransitionNeedsAttention(
	ctx context.Context,
	sessionID, reason, lastErr string,
) (incidentSeq int, transitioned bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var curState, curReason string
	if err := tx.QueryRowContext(ctx,
		`SELECT state, reason, incident_seq FROM supervised_runs WHERE session_id = ?`, sessionID,
	).Scan(&curState, &curReason, &incidentSeq); err != nil {
		return 0, false, err
	}
	now := formatTS(time.Now())
	if curState == RunStateNeedsAttention && curReason == reason && incidentSeq > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE supervised_runs SET last_error = ?, updated_at = ? WHERE session_id = ?`, lastErr, now, sessionID); err != nil {
			return 0, false, err
		}
		return incidentSeq, false, tx.Commit()
	}

	nextSeq := incidentSeq + 1
	if _, err := tx.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, incident_seq = ?, next_retry_at = '', last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateNeedsAttention, reason, nextSeq, lastErr, now, sessionID,
	); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return nextSeq, true, nil
}

// ApproveRun updates acknowledged_intents_json and transitions a needs_attention
// run back into active/backoff for recovery.
func (s *Store) ApproveRun(ctx context.Context, sessionID, action string, intentIDs []string) (SupervisedRun, error) {
	return s.ApproveRunForIncident(ctx, sessionID, action, intentIDs, 0)
}

// ApproveRunForIncident atomically validates that the run is currently in
// needs_attention (and matches expectedIncidentSeq when > 0) before recording
// acknowledged intents and transitioning back to active or backoff.
func (s *Store) ApproveRunForIncident(ctx context.Context, sessionID, action string, intentIDs []string, expectedIncidentSeq int) (SupervisedRun, error) {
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
	if run.State != RunStateNeedsAttention {
		return SupervisedRun{}, fmt.Errorf("supervised run %q is in state %q (approval requires %s)", sessionID, run.State, RunStateNeedsAttention)
	}
	if expectedIncidentSeq > 0 && run.IncidentSeq != expectedIncidentSeq {
		return SupervisedRun{}, fmt.Errorf("supervised run %q incident_seq mismatch: current=%d expected=%d", sessionID, run.IncidentSeq, expectedIncidentSeq)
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
		// Reset automatic retry budget for the human-approved retry cycle; the
		// supervisor keys the approved attempt on incident_seq so repeated
		// approvals always produce fresh idempotent attempt keys without burning
		// automatic transient-retry attempts.
		attemptCount = 0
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
		job.ExecMode = string(policy.SandboxWorkspaceWrite)
	}
	if job.CreatedAt == "" {
		job.CreatedAt = formatTS(now)
	}
	job.UpdatedAt = formatTS(now)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO scheduled_jobs (
			id, name, schedule, cwd, prompt, exec_mode, model, policy_json, enabled, next_run_at, last_run_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			schedule = excluded.schedule,
			cwd = excluded.cwd,
			prompt = excluded.prompt,
			exec_mode = excluded.exec_mode,
			model = excluded.model,
			policy_json = excluded.policy_json,
			enabled = excluded.enabled,
			next_run_at = excluded.next_run_at,
			updated_at = excluded.updated_at`,
		job.ID, job.Name, job.Schedule, job.CWD, job.Prompt, job.ExecMode,
		job.Model, job.PolicyJSON, boolToInt(job.Enabled), job.NextRunAt, job.LastRunAt, job.CreatedAt, job.UpdatedAt,
	)
	return job, err
}

// ListScheduledJobs returns all configured scheduled jobs.
func (s *Store) ListScheduledJobs(ctx context.Context) ([]ScheduledJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, schedule, cwd, prompt, exec_mode, model, policy_json, enabled, next_run_at, last_run_at, created_at, updated_at
		FROM scheduled_jobs ORDER BY created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ScheduledJob
	for rows.Next() {
		var j ScheduledJob
		var en int
		if err := rows.Scan(&j.ID, &j.Name, &j.Schedule, &j.CWD, &j.Prompt, &j.ExecMode, &j.Model, &j.PolicyJSON, &en, &j.NextRunAt, &j.LastRunAt, &j.CreatedAt, &j.UpdatedAt); err != nil {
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
		SELECT id, name, schedule, cwd, prompt, exec_mode, model, policy_json, next_run_at
		FROM scheduled_jobs
		WHERE enabled != 0 AND next_run_at <= ?
		ORDER BY next_run_at ASC`, nowStr)
	if err != nil {
		return 0, err
	}
	type dueJob struct {
		id, name, schedule, cwd, prompt, execMode, model, policyJSON, nextRunAt string
	}
	var due []dueJob
	for rows.Next() {
		var d dueJob
		if err := rows.Scan(&d.id, &d.name, &d.schedule, &d.cwd, &d.prompt, &d.execMode, &d.model, &d.policyJSON, &d.nextRunAt); err != nil {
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
			execMode = string(policy.SandboxWorkspaceWrite)
		}
		eventID := fmt.Sprintf("job:%s:%s", j.id, j.nextRunAt)
		res, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO event_queue (
				id, job_id, cwd, prompt, exec_mode, model, policy_json, status, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			eventID, j.id, j.cwd, j.prompt, execMode, j.model, j.policyJSON, QueueStatusQueued, nowStr, nowStr,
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

// EnqueueEvent idempotently inserts one event into event_queue (default exec_mode = workspace-write).
func (s *Store) EnqueueEvent(ctx context.Context, ev QueueEvent) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	if strings.TrimSpace(ev.ExecMode) == "" {
		ev.ExecMode = string(policy.SandboxWorkspaceWrite)
	}
	if ev.CreatedAt == "" {
		ev.CreatedAt = now
	}
	ev.UpdatedAt = now
	res, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO event_queue (
			id, job_id, cwd, prompt, exec_mode, model, policy_json, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.ID, ev.JobID, ev.CWD, ev.Prompt, ev.ExecMode, ev.Model, ev.PolicyJSON, QueueStatusQueued, ev.CreatedAt, ev.UpdatedAt,
	)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

const queueEventCols = `
	id, job_id, cwd, prompt, exec_mode, model, policy_json, status,
	session_id, session_db, journal_dir, active_attempt_key, result_summary, error,
	created_at, updated_at, settled_at`

func scanQueueEvent(row interface{ Scan(...any) error }) (QueueEvent, error) {
	var e QueueEvent
	err := row.Scan(
		&e.ID, &e.JobID, &e.CWD, &e.Prompt, &e.ExecMode, &e.Model, &e.PolicyJSON, &e.Status,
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
		  AND NOT EXISTS (
			SELECT 1 FROM supervised_runs sr
			WHERE sr.source = 'queue' AND sr.cwd = q.cwd AND sr.state IN (?, ?, ?)
		  )
		ORDER BY q.created_at ASC, q.id ASC
		LIMIT 1`, QueueStatusQueued, QueueStatusRunning, RunStateActive, RunStateBackoff, RunStateParked)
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
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO daemon_events (at, component, kind, session_id, message, error, meta_json)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		formatTS(time.Now()), component, kind, sessionID, message, errMsg, metaJSON,
	); err != nil {
		slog.Warn("daemon: record event", "component", component, "kind", kind, "session_id", sessionID, "error", err)
	}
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
