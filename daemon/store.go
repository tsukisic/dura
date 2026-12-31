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
	"strings"
	"sync"
	"time"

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
	interrupted_policy TEXT NOT NULL DEFAULT '',
	interrupted_tools_json TEXT NOT NULL DEFAULT '[]',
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
	interrupted_policy TEXT NOT NULL DEFAULT '',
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
	interrupted_policy TEXT NOT NULL DEFAULT '',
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
	SessionID                string                    `json:"sessionId"`
	SessionDB                string                    `json:"sessionDb"`
	JournalDir               string                    `json:"journalDir,omitempty"`
	CWD                      string                    `json:"cwd,omitempty"`
	Source                   string                    `json:"source"`
	State                    string                    `json:"state"`
	Reason                   string                    `json:"reason,omitempty"`
	IncidentSeq              int                       `json:"incidentSeq"`
	AcknowledgedIntentsJSON  string                    `json:"acknowledgedIntentsJson,omitempty"`
	Model                    string                    `json:"model,omitempty"`
	ThinkingLevel            string                    `json:"thinkingLevel,omitempty"`
	ApprovalMode             string                    `json:"approvalMode,omitempty"`
	ActiveExecMode           string                    `json:"activeExecMode"`
	ActiveSandboxPolicyJSON  string                    `json:"activeSandboxPolicyJson,omitempty"`
	PendingExecMode          string                    `json:"pendingExecMode,omitempty"`
	PendingSandboxPolicyJSON string                    `json:"pendingSandboxPolicyJson,omitempty"`
	PolicySnapshotVersion    int                       `json:"policySnapshotVersion,omitempty"`
	ActivePolicyJSON         string                    `json:"activePolicyJson,omitempty"`
	PendingPolicyJSON        string                    `json:"pendingPolicyJson,omitempty"`
	InterruptedPolicy        InterruptedRecoveryPolicy `json:"interruptedPolicy,omitempty"`
	InterruptedTools         []InterruptedToolSummary  `json:"interruptedTools,omitempty"`
	BaseTurnKey              string                    `json:"baseTurnKey,omitempty"`
	ActiveAttemptKey         string                    `json:"activeAttemptKey,omitempty"`
	AttemptCount             int                       `json:"attemptCount"`
	NextRetryAt              string                    `json:"nextRetryAt,omitempty"`
	EphemeralMCPBound        bool                      `json:"ephemeralMcpBound"`
	LastError                string                    `json:"lastError,omitempty"`
	CreatedAt                string                    `json:"createdAt"`
	UpdatedAt                string                    `json:"updatedAt"`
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
	ID                string                    `json:"id"`
	Name              string                    `json:"name,omitempty"`
	Schedule          string                    `json:"schedule"`
	CWD               string                    `json:"cwd"`
	Prompt            string                    `json:"prompt"`
	ExecMode          string                    `json:"execMode"`
	Model             string                    `json:"model,omitempty"`
	PolicyJSON        string                    `json:"policyJson,omitempty"`
	InterruptedPolicy InterruptedRecoveryPolicy `json:"interruptedPolicy,omitempty"`
	Enabled           bool                      `json:"enabled"`
	NextRunAt         string                    `json:"nextRunAt"`
	LastRunAt         string                    `json:"lastRunAt,omitempty"`
	CreatedAt         string                    `json:"createdAt"`
	UpdatedAt         string                    `json:"updatedAt"`
}

// QueueEvent mirrors one row in daemon.db's event_queue table.
type QueueEvent struct {
	ID                string                    `json:"id"`
	JobID             string                    `json:"jobId,omitempty"`
	CWD               string                    `json:"cwd"`
	Prompt            string                    `json:"prompt"`
	ExecMode          string                    `json:"execMode"`
	Model             string                    `json:"model,omitempty"`
	PolicyJSON        string                    `json:"policyJson,omitempty"`
	InterruptedPolicy InterruptedRecoveryPolicy `json:"interruptedPolicy,omitempty"`
	Status            string                    `json:"status"`
	SessionID         string                    `json:"sessionId,omitempty"`
	SessionDB         string                    `json:"sessionDb,omitempty"`
	JournalDir        string                    `json:"journalDir,omitempty"`
	ActiveAttemptKey  string                    `json:"activeAttemptKey,omitempty"`
	ResultSummary     string                    `json:"resultSummary,omitempty"`
	Error             string                    `json:"error,omitempty"`
	CreatedAt         string                    `json:"createdAt"`
	UpdatedAt         string                    `json:"updatedAt"`
	SettledAt         string                    `json:"settledAt,omitempty"`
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

// dbTableVersion combines the in-process mutation sequence for a table with
// SQLite's PRAGMA data_version (which bumps whenever any external connection
// commits to daemon.db). Equal versions guarantee no row mutations occurred.
type dbTableVersion struct {
	localSeq    uint64
	dataVersion int64
}

type pendingDaemonEvent struct {
	seq   uint64
	event DaemonEvent
}

// Store owns the SQLite WAL daemon.db state for durad.
type Store struct {
	mu   sync.Mutex
	path string
	db   *sql.DB

	// Ordered in-process event observer state. Lock hierarchy is strictly
	// s.mu -> s.eventPubMu; observer callbacks always run outside both locks.
	eventPubMu        sync.Mutex
	eventPubCond      *sync.Cond
	onEvent           func(DaemonEvent)
	pendingEvents     []pendingDaemonEvent
	enqueuedEventSeq  uint64
	publishedEventSeq uint64
	drainingEvents    bool

	// In-process table mutation counters (guarded by mu).
	runsSeq  uint64
	jobsSeq  uint64
	queueSeq uint64

	// Idle fast-path caches (guarded by mu), always validated against both
	// local mutation sequences and SQLite PRAGMA data_version.
	jobsNextValid   bool
	jobsNextVer     dbTableVersion
	jobsHasEnabled  bool
	jobsEarliestTS  string
	runningEmptyOK  bool
	runningEmptyVer dbTableVersion
	claimEmptyOK    bool
	claimEmptyRuns  uint64
	claimEmptyVer   dbTableVersion
}

func (s *Store) dataVersionLocked(ctx context.Context) (int64, error) {
	var dv int64
	if err := s.db.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&dv); err != nil {
		return 0, err
	}
	return dv, nil
}

// SupervisedRunsVersion returns the current (in-process + external) version
// token for supervised_runs so idle supervisor sweeps avoid full-table scans
// when no rows have changed.
func (s *Store) SupervisedRunsVersion(ctx context.Context) (dbTableVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	dv, err := s.dataVersionLocked(ctx)
	if err != nil {
		return dbTableVersion{}, err
	}
	return dbTableVersion{localSeq: s.runsSeq, dataVersion: dv}, nil
}

func (s *Store) markRunsMutatedLocked() {
	s.runsSeq++
	s.claimEmptyOK = false
}

func (s *Store) markJobsMutatedLocked() {
	s.jobsSeq++
	s.jobsNextValid = false
}

func (s *Store) markQueueMutatedLocked() {
	s.queueSeq++
	s.runningEmptyOK = false
	s.claimEmptyOK = false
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
	if err := ensureLoopsSchema(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("daemon: initialize durable_loops schema: %w", err), db.Close())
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
		{"interrupted_policy", `ALTER TABLE supervised_runs ADD COLUMN interrupted_policy TEXT NOT NULL DEFAULT ''`},
		{"interrupted_tools_json", `ALTER TABLE supervised_runs ADD COLUMN interrupted_tools_json TEXT NOT NULL DEFAULT '[]'`},
	}); err != nil {
		return err
	}
	if err := ensureSupervisedRunsApprovalCheck(ctx, db); err != nil {
		return err
	}
	if err := migrateTableColumns(ctx, db, "scheduled_jobs", []columnMigration{
		{"policy_json", `ALTER TABLE scheduled_jobs ADD COLUMN policy_json TEXT NOT NULL DEFAULT ''`},
		{"interrupted_policy", `ALTER TABLE scheduled_jobs ADD COLUMN interrupted_policy TEXT NOT NULL DEFAULT ''`},
	}); err != nil {
		return err
	}
	return migrateTableColumns(ctx, db, "event_queue", []columnMigration{
		{"policy_json", `ALTER TABLE event_queue ADD COLUMN policy_json TEXT NOT NULL DEFAULT ''`},
		{"interrupted_policy", `ALTER TABLE event_queue ADD COLUMN interrupted_policy TEXT NOT NULL DEFAULT ''`},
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

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// sortableRFC3339Nano uses fixed 9-digit fractional seconds so SQLite string
// comparisons (<=, ORDER BY) are strictly monotonic with chronological time
// (unlike time.RFC3339Nano, which strips trailing zeros and makes ".12345Z" > ".123451Z").
const sortableRFC3339Nano = "2006-01-02T15:04:05.000000000Z"

func formatTS(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(sortableRFC3339Nano)
}
