package daemon

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tsukisic/dura/internal/policy"
)

// Trigger kinds persisted in durable_loops.trigger_kind.
const (
	LoopTriggerImmediate = "immediate"
	LoopTriggerSchedule  = "schedule"
	LoopTriggerSignal    = "signal"
)

// Session scopes persisted in durable_loops.scope.
const (
	LoopScopeSameSession  = "same_session"
	LoopScopeFreshSession = "fresh_session"
)

// Lifecycle states persisted in durable_loops.state.
const (
	LoopStateActive         = "active"
	LoopStateSleeping       = "sleeping"
	LoopStateWaitingSignal  = "waiting_signal"
	LoopStatePaused         = "paused"
	LoopStateCompleted      = "completed"
	LoopStateFailed         = "failed"
	LoopStateCanceled       = "canceled"
	LoopStateNeedsAttention = "needs_attention"
)

// MaxLoopPayloadBytes caps incoming signal/webhook payloads stored in durable_loops.
const MaxLoopPayloadBytes = 64 * 1024

var (
	// ErrLoopNotFound indicates the requested durable loop does not exist.
	ErrLoopNotFound = errors.New("daemon: durable loop not found")
	// ErrLoopPaused indicates a signal or action was rejected because the loop is paused.
	ErrLoopPaused = errors.New("daemon: durable loop is paused")
	// ErrLoopTerminal indicates a mutation was rejected because the loop is already terminal.
	ErrLoopTerminal = errors.New("daemon: durable loop is in a terminal state")
	// ErrLoopInvalidState indicates a state transition is not permitted from the loop's current state.
	ErrLoopInvalidState = errors.New("daemon: durable loop state transition not allowed")
	// ErrLoopPayloadTooLarge indicates a signal payload exceeds MaxLoopPayloadBytes.
	ErrLoopPayloadTooLarge = errors.New("daemon: loop signal payload exceeds maximum size")
)

// IsTerminalLoopState reports whether state is a terminal durable_loops state.
func IsTerminalLoopState(state string) bool {
	switch state {
	case LoopStateCompleted, LoopStateFailed, LoopStateCanceled:
		return true
	default:
		return false
	}
}

func isValidLoopState(state string) bool {
	switch state {
	case LoopStateActive, LoopStateSleeping, LoopStateWaitingSignal, LoopStatePaused,
		LoopStateCompleted, LoopStateFailed, LoopStateCanceled, LoopStateNeedsAttention:
		return true
	default:
		return false
	}
}

// DurableLoop mirrors one row in daemon.db's durable_loops table.
type DurableLoop struct {
	ID                   string                    `json:"id"`
	Name                 string                    `json:"name,omitempty"`
	TriggerKind          string                    `json:"triggerKind"`
	Schedule             string                    `json:"schedule,omitempty"`
	Scope                string                    `json:"scope"`
	SessionID            string                    `json:"sessionId,omitempty"`
	SessionDB            string                    `json:"sessionDb,omitempty"`
	JournalDir           string                    `json:"journalDir,omitempty"`
	CWD                  string                    `json:"cwd"`
	Prompt               string                    `json:"prompt"`
	ExecMode             string                    `json:"execMode"`
	Model                string                    `json:"model,omitempty"`
	PolicyJSON           string                    `json:"policyJson,omitempty"`
	InterruptedPolicy    InterruptedRecoveryPolicy `json:"interruptedPolicy,omitempty"`
	MaxRuns              int                       `json:"maxRuns"`
	RunCount             int                       `json:"runCount"`
	ClaimSeq             int64                     `json:"claimSeq,omitempty"`
	VerifyCmd            string                    `json:"verifyCmd,omitempty"`
	WebhookSecret        string                    `json:"-"`
	HasWebhookSecret     bool                      `json:"hasWebhookSecret,omitempty"`
	State                string                    `json:"state"`
	NextRunAt            string                    `json:"nextRunAt,omitempty"`
	LastRunAt            string                    `json:"lastRunAt,omitempty"`
	SignalPending        bool                      `json:"signalPending,omitempty"`
	SignalSeq            int64                     `json:"signalSeq,omitempty"`
	ClaimedSignalSeq     int64                     `json:"claimedSignalSeq,omitempty"`
	PendingSignalPayload string                    `json:"pendingSignalPayload,omitempty"`
	LastVerifyOutput     string                    `json:"lastVerifyOutput,omitempty"`
	LastError            string                    `json:"lastError,omitempty"`
	ActiveTurnKey        string                    `json:"activeTurnKey,omitempty"`
	CreatedAt            string                    `json:"createdAt"`
	UpdatedAt            string                    `json:"updatedAt"`
}

const durableLoopsSchema = `
CREATE TABLE IF NOT EXISTS durable_loops (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT '',
	trigger_kind TEXT NOT NULL CHECK (trigger_kind IN ('immediate', 'schedule', 'signal')),
	schedule TEXT NOT NULL DEFAULT '',
	scope TEXT NOT NULL DEFAULT 'same_session' CHECK (scope IN ('same_session', 'fresh_session')),
	session_id TEXT NOT NULL DEFAULT '',
	session_db TEXT NOT NULL DEFAULT '',
	journal_dir TEXT NOT NULL DEFAULT '',
	cwd TEXT NOT NULL,
	prompt TEXT NOT NULL,
	exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
	model TEXT NOT NULL DEFAULT '',
	policy_json TEXT NOT NULL DEFAULT '',
	interrupted_policy TEXT NOT NULL DEFAULT '',
	max_runs INTEGER NOT NULL DEFAULT 0,
	run_count INTEGER NOT NULL DEFAULT 0,
	claim_seq INTEGER NOT NULL DEFAULT 0,
	verify_cmd TEXT NOT NULL DEFAULT '',
	webhook_secret TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL CHECK (state IN ('active', 'sleeping', 'waiting_signal', 'paused', 'completed', 'failed', 'canceled', 'needs_attention')),
	next_run_at TEXT NOT NULL DEFAULT '',
	last_run_at TEXT NOT NULL DEFAULT '',
	signal_pending INTEGER NOT NULL DEFAULT 0,
	signal_seq INTEGER NOT NULL DEFAULT 0,
	claimed_signal_seq INTEGER NOT NULL DEFAULT 0,
	pending_signal_payload TEXT NOT NULL DEFAULT '',
	last_verify_output TEXT NOT NULL DEFAULT '',
	last_error TEXT NOT NULL DEFAULT '',
	active_turn_key TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_durable_loops_state_next ON durable_loops (state, next_run_at, created_at);
CREATE INDEX IF NOT EXISTS idx_durable_loops_cwd_state ON durable_loops (cwd, state);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
	loop_id TEXT NOT NULL,
	idempotency_key TEXT NOT NULL,
	received_at TEXT NOT NULL,
	PRIMARY KEY (loop_id, idempotency_key)
);
`

const durableLoopCols = `
	id, name, trigger_kind, schedule, scope,
	session_id, session_db, journal_dir, cwd, prompt,
	exec_mode, model, policy_json, interrupted_policy,
	max_runs, run_count, claim_seq, verify_cmd, webhook_secret,
	state, next_run_at, last_run_at,
	signal_pending, signal_seq, claimed_signal_seq, pending_signal_payload,
	last_verify_output, last_error, active_turn_key,
	created_at, updated_at`

func ensureLoopsSchema(ctx context.Context, db *sql.DB) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if db == nil {
		return errors.New("daemon: nil sqlite handle for durable_loops schema")
	}
	if _, err := db.ExecContext(ctx, durableLoopsSchema); err != nil {
		return fmt.Errorf("daemon: initialize durable_loops schema: %w", err)
	}
	if err := migrateTableColumns(ctx, db, "durable_loops", []columnMigration{
		{"claim_seq", `ALTER TABLE durable_loops ADD COLUMN claim_seq INTEGER NOT NULL DEFAULT 0`},
	}); err != nil {
		return fmt.Errorf("daemon: migrate durable_loops schema: %w", err)
	}
	return nil
}

// EnsureLoopsSchema initializes the durable_loops and webhook_deliveries tables
// on an open daemon.db Store.
func (s *Store) EnsureLoopsSchema(ctx context.Context) error {
	if s == nil {
		return errors.New("daemon: nil store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return ensureLoopsSchema(ctx, s.db)
}

func scanDurableLoop(row interface{ Scan(...any) error }) (DurableLoop, error) {
	var (
		l                 DurableLoop
		interruptedPolicy string
		signalPending     int
	)
	err := row.Scan(
		&l.ID, &l.Name, &l.TriggerKind, &l.Schedule, &l.Scope,
		&l.SessionID, &l.SessionDB, &l.JournalDir, &l.CWD, &l.Prompt,
		&l.ExecMode, &l.Model, &l.PolicyJSON, &interruptedPolicy,
		&l.MaxRuns, &l.RunCount, &l.ClaimSeq, &l.VerifyCmd, &l.WebhookSecret,
		&l.State, &l.NextRunAt, &l.LastRunAt,
		&signalPending, &l.SignalSeq, &l.ClaimedSignalSeq, &l.PendingSignalPayload,
		&l.LastVerifyOutput, &l.LastError, &l.ActiveTurnKey,
		&l.CreatedAt, &l.UpdatedAt,
	)
	if err != nil {
		return DurableLoop{}, err
	}
	l.InterruptedPolicy = InterruptedRecoveryPolicy(interruptedPolicy)
	l.SignalPending = signalPending != 0
	l.HasWebhookSecret = strings.TrimSpace(l.WebhookSecret) != ""
	return l, nil
}

func generateLoopID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("daemon: generate loop id: %w", err)
	}
	return "loop-" + hex.EncodeToString(buf[:]), nil
}

func rollbackTx(tx *sql.Tx, op string) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		slog.Warn("daemon: rollback transaction", "op", op, "error", err)
	}
}

func closeRows(rows *sql.Rows, op string) {
	if err := rows.Close(); err != nil {
		slog.Warn("daemon: close sql rows", "op", op, "error", err)
	}
}

// CreateLoop validates and persists a new durable loop in daemon.db.
func (s *Store) CreateLoop(ctx context.Context, loop DurableLoop) (DurableLoop, error) {
	if err := ctx.Err(); err != nil {
		return DurableLoop{}, err
	}
	if s == nil {
		return DurableLoop{}, errors.New("daemon: nil store")
	}

	now := time.Now().UTC()
	loop.ID = strings.TrimSpace(loop.ID)
	if loop.ID == "" {
		id, err := generateLoopID()
		if err != nil {
			return DurableLoop{}, err
		}
		loop.ID = id
	}
	loop.Name = strings.TrimSpace(loop.Name)
	loop.TriggerKind = strings.TrimSpace(loop.TriggerKind)
	loop.Schedule = strings.TrimSpace(loop.Schedule)
	loop.Scope = strings.TrimSpace(loop.Scope)
	if loop.Scope == "" {
		loop.Scope = LoopScopeSameSession
	}
	switch loop.Scope {
	case LoopScopeSameSession, LoopScopeFreshSession:
	default:
		return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid scope %q", loop.ID, loop.Scope)
	}

	loop.CWD = NormalizeSessionCWD(loop.CWD)
	if loop.CWD == "" {
		return DurableLoop{}, fmt.Errorf("daemon: loop %s cwd is required", loop.ID)
	}

	loop.Prompt = strings.TrimSpace(loop.Prompt)
	if loop.Prompt == "" {
		return DurableLoop{}, fmt.Errorf("daemon: loop %s prompt is required", loop.ID)
	}
	if loop.MaxRuns < 0 {
		return DurableLoop{}, fmt.Errorf("daemon: loop %s max_runs must be >= 0", loop.ID)
	}

	execModeRaw := strings.TrimSpace(loop.ExecMode)
	if execModeRaw == "" {
		execModeRaw = string(policy.SandboxWorkspaceWrite)
	}
	parsedMode, err := policy.DecodeStoredMode(execModeRaw)
	if err != nil {
		return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid exec_mode %q: %w", loop.ID, execModeRaw, err)
	}
	loop.ExecMode = string(parsedMode)
	loop.Model = strings.TrimSpace(loop.Model)
	loop.PolicyJSON = strings.TrimSpace(loop.PolicyJSON)
	if loop.PolicyJSON != "" {
		if _, err := decodeRunPolicy(loop.PolicyJSON, loop.ExecMode, nil); err != nil {
			return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid policy_json: %w", loop.ID, err)
		}
	}

	interruptedPolicy, _, err := parseOptionalInterruptedPolicy(loop.InterruptedPolicy)
	if err != nil {
		return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid interrupted_policy %q: %w", loop.ID, loop.InterruptedPolicy, err)
	}
	loop.InterruptedPolicy = interruptedPolicy
	loop.VerifyCmd = strings.TrimSpace(loop.VerifyCmd)
	loop.NextRunAt = strings.TrimSpace(loop.NextRunAt)

	switch loop.TriggerKind {
	case LoopTriggerImmediate:
		if loop.Schedule != "" {
			return DurableLoop{}, fmt.Errorf("daemon: loop %s immediate trigger must not specify schedule", loop.ID)
		}
		loop.State = LoopStateSleeping
		if loop.NextRunAt == "" {
			loop.NextRunAt = formatTS(now)
		}
	case LoopTriggerSchedule:
		if loop.Schedule == "" {
			return DurableLoop{}, fmt.Errorf("daemon: loop %s schedule trigger requires schedule expression", loop.ID)
		}
		nextAt, err := ParseScheduleExpr(loop.Schedule, now)
		if err != nil {
			return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid schedule %q: %w", loop.ID, loop.Schedule, err)
		}
		loop.State = LoopStateSleeping
		if loop.NextRunAt == "" {
			loop.NextRunAt = formatTS(nextAt)
		}
	case LoopTriggerSignal:
		if loop.Schedule != "" {
			return DurableLoop{}, fmt.Errorf("daemon: loop %s signal trigger must not specify schedule", loop.ID)
		}
		loop.State = LoopStateWaitingSignal
		loop.NextRunAt = ""
	default:
		return DurableLoop{}, fmt.Errorf("daemon: loop %s invalid trigger_kind %q", loop.ID, loop.TriggerKind)
	}

	loop.RunCount = 0
	loop.ClaimSeq = 0
	loop.LastRunAt = ""
	loop.SignalPending = false
	loop.SignalSeq = 0
	loop.ClaimedSignalSeq = 0
	loop.PendingSignalPayload = ""
	loop.LastVerifyOutput = ""
	loop.LastError = ""
	loop.ActiveTurnKey = ""
	loop.CreatedAt = formatTS(now)
	loop.UpdatedAt = formatTS(now)
	loop.HasWebhookSecret = strings.TrimSpace(loop.WebhookSecret) != ""

	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO durable_loops (
			id, name, trigger_kind, schedule, scope,
			session_id, session_db, journal_dir, cwd, prompt,
			exec_mode, model, policy_json, interrupted_policy,
			max_runs, run_count, claim_seq, verify_cmd, webhook_secret,
			state, next_run_at, last_run_at,
			signal_pending, signal_seq, claimed_signal_seq, pending_signal_payload,
			last_verify_output, last_error, active_turn_key,
			created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		loop.ID, loop.Name, loop.TriggerKind, loop.Schedule, loop.Scope,
		loop.SessionID, loop.SessionDB, loop.JournalDir, loop.CWD, loop.Prompt,
		loop.ExecMode, loop.Model, loop.PolicyJSON, string(loop.InterruptedPolicy),
		loop.MaxRuns, loop.RunCount, loop.ClaimSeq, loop.VerifyCmd, loop.WebhookSecret,
		loop.State, loop.NextRunAt, loop.LastRunAt,
		boolToInt(loop.SignalPending), loop.SignalSeq, loop.ClaimedSignalSeq, loop.PendingSignalPayload,
		loop.LastVerifyOutput, loop.LastError, loop.ActiveTurnKey,
		loop.CreatedAt, loop.UpdatedAt,
	)
	if err != nil {
		return DurableLoop{}, err
	}
	return loop, nil
}

// GetLoop fetches a single durable loop by ID.
func (s *Store) GetLoop(ctx context.Context, id string) (DurableLoop, bool, error) {
	if err := ctx.Err(); err != nil {
		return DurableLoop{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	loop, err := scanDurableLoop(s.db.QueryRowContext(ctx, `SELECT `+durableLoopCols+` FROM durable_loops WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return DurableLoop{}, false, nil
	}
	if err != nil {
		return DurableLoop{}, false, err
	}
	return loop, true, nil
}

// ListLoops returns durable loops optionally filtered by states.
func (s *Store) ListLoops(ctx context.Context, states ...string) ([]DurableLoop, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	query := `SELECT ` + durableLoopCols + ` FROM durable_loops`
	var args []any
	if len(states) > 0 {
		placeholders := make([]string, len(states))
		for i, st := range states {
			placeholders[i] = "?"
			args = append(args, st)
		}
		query += ` WHERE state IN (` + strings.Join(placeholders, ",") + `)`
	}
	query += ` ORDER BY created_at ASC, id ASC`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer closeRows(rows, "ListLoops")
	var out []DurableLoop
	for rows.Next() {
		l, err := scanDurableLoop(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CountLoops returns the total number of persisted durable loops.
func (s *Store) CountLoops(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM durable_loops`).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

// PauseLoop transitions a non-terminal loop to paused.
func (s *Store) PauseLoop(ctx context.Context, id string) (DurableLoop, error) {
	if err := ctx.Err(); err != nil {
		return DurableLoop{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DurableLoop{}, err
	}
	defer rollbackTx(tx, "PauseLoop")

	loop, err := scanDurableLoop(tx.QueryRowContext(ctx, `SELECT `+durableLoopCols+` FROM durable_loops WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return DurableLoop{}, fmt.Errorf("%w: %s", ErrLoopNotFound, id)
	}
	if err != nil {
		return DurableLoop{}, err
	}
	if IsTerminalLoopState(loop.State) {
		return DurableLoop{}, fmt.Errorf("%w: loop %q is %s", ErrLoopTerminal, id, loop.State)
	}
	if loop.State == LoopStateActive {
		return DurableLoop{}, fmt.Errorf("%w: loop %q is active (wait for the active tick to finish before pausing)", ErrLoopInvalidState, id)
	}
	now := formatTS(time.Now().UTC())
	if _, err := tx.ExecContext(ctx, `
		UPDATE durable_loops
		SET state = ?, active_turn_key = '', claimed_signal_seq = 0, updated_at = ?
		WHERE id = ?`,
		LoopStatePaused, now, id,
	); err != nil {
		return DurableLoop{}, err
	}
	loop.State = LoopStatePaused
	loop.ActiveTurnKey = ""
	loop.ClaimedSignalSeq = 0
	loop.UpdatedAt = now
	if err := tx.Commit(); err != nil {
		return DurableLoop{}, err
	}
	return loop, nil
}

// ResumeLoop transitions a paused or needs_attention loop back to its ready
// parked state (sleeping or waiting_signal), recomputing next_run_at.
func (s *Store) ResumeLoop(ctx context.Context, id string) (DurableLoop, error) {
	if err := ctx.Err(); err != nil {
		return DurableLoop{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DurableLoop{}, err
	}
	defer rollbackTx(tx, "ResumeLoop")

	loop, err := scanDurableLoop(tx.QueryRowContext(ctx, `SELECT `+durableLoopCols+` FROM durable_loops WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return DurableLoop{}, fmt.Errorf("%w: %s", ErrLoopNotFound, id)
	}
	if err != nil {
		return DurableLoop{}, err
	}
	if loop.State != LoopStatePaused && loop.State != LoopStateNeedsAttention {
		return DurableLoop{}, fmt.Errorf("%w: loop %q is %s (resume requires paused or needs_attention)", ErrLoopInvalidState, id, loop.State)
	}

	now := time.Now().UTC()
	nowStr := formatTS(now)
	var nextState, nextRunAt string
	switch loop.TriggerKind {
	case LoopTriggerImmediate:
		nextState = LoopStateSleeping
		nextRunAt = nowStr
	case LoopTriggerSchedule:
		nextAt, err := ParseScheduleExpr(loop.Schedule, now)
		if err != nil {
			return DurableLoop{}, fmt.Errorf("daemon: resume loop %q schedule %q: %w", id, loop.Schedule, err)
		}
		nextState = LoopStateSleeping
		nextRunAt = formatTS(nextAt)
	case LoopTriggerSignal:
		nextState = LoopStateWaitingSignal
		nextRunAt = ""
	default:
		return DurableLoop{}, fmt.Errorf("daemon: resume loop %q unknown trigger_kind %q", id, loop.TriggerKind)
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE durable_loops
		SET state = ?, next_run_at = ?, last_error = '', active_turn_key = '', claimed_signal_seq = 0, updated_at = ?
		WHERE id = ?`,
		nextState, nextRunAt, nowStr, id,
	); err != nil {
		return DurableLoop{}, err
	}
	loop.State = nextState
	loop.NextRunAt = nextRunAt
	loop.LastError = ""
	loop.ActiveTurnKey = ""
	loop.ClaimedSignalSeq = 0
	loop.UpdatedAt = nowStr
	if err := tx.Commit(); err != nil {
		return DurableLoop{}, err
	}
	return loop, nil
}

// DeleteLoop removes a durable loop and its webhook_deliveries records in a single transaction.
func (s *Store) DeleteLoop(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer rollbackTx(tx, "DeleteLoop")

	if _, err := tx.ExecContext(ctx, `DELETE FROM webhook_deliveries WHERE loop_id = ?`, id); err != nil {
		return false, err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM durable_loops WHERE id = ?`, id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return n > 0, nil
}

// ClaimNextDueLoop atomically claims the oldest due durable loop whose cwd has
// no other active loop, running queue event, or live queue/loop supervised run.
func (s *Store) ClaimNextDueLoop(
	ctx context.Context,
	now time.Time,
	derivePaths func(loop DurableLoop, claimSeq int64) (sessionID, sessionDB, journalDir, turnKey string),
) (DurableLoop, bool, error) {
	if err := ctx.Err(); err != nil {
		return DurableLoop{}, false, err
	}
	if derivePaths == nil {
		return DurableLoop{}, false, errors.New("daemon: ClaimNextDueLoop requires derivePaths")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return DurableLoop{}, false, err
	}
	defer rollbackTx(tx, "ClaimNextDueLoop")

	nowStr := formatTS(now.UTC())
	row := tx.QueryRowContext(ctx, `
		SELECT `+durableLoopCols+`
		FROM durable_loops l
		WHERE (
			(l.state = ? AND ((l.next_run_at <> '' AND l.next_run_at <= ?) OR l.signal_pending <> 0))
			OR (l.state = ? AND l.signal_pending <> 0)
		)
		  AND NOT EXISTS (
			SELECT 1 FROM durable_loops al WHERE al.state = ? AND al.cwd = l.cwd
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM event_queue r WHERE r.status = ? AND r.cwd = l.cwd
		  )
		  AND NOT EXISTS (
			SELECT 1 FROM supervised_runs sr
			WHERE sr.source IN ('queue', 'loop') AND sr.cwd = l.cwd AND sr.state IN (?, ?, ?)
		  )
		ORDER BY
			CASE WHEN l.next_run_at <> '' AND l.next_run_at <= ? THEN l.next_run_at ELSE l.updated_at END ASC,
			l.created_at ASC,
			l.id ASC
		LIMIT 1`,
		LoopStateSleeping, nowStr,
		LoopStateWaitingSignal,
		LoopStateActive,
		QueueStatusRunning,
		RunStateActive, RunStateBackoff, RunStateParked,
		nowStr,
	)
	loop, err := scanDurableLoop(row)
	if errors.Is(err, sql.ErrNoRows) {
		return DurableLoop{}, false, nil
	}
	if err != nil {
		return DurableLoop{}, false, err
	}

	nextClaimSeq := loop.ClaimSeq + 1
	sessionID, sessionDB, journalDir, turnKey := derivePaths(loop, nextClaimSeq)
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(sessionDB) == "" || strings.TrimSpace(turnKey) == "" {
		return DurableLoop{}, false, fmt.Errorf("daemon: derivePaths returned incomplete metadata for loop %s", loop.ID)
	}

	claimedSignalSeq := int64(0)
	if loop.SignalPending {
		claimedSignalSeq = loop.SignalSeq
	}
	prevState := loop.State
	res, err := tx.ExecContext(ctx, `
		UPDATE durable_loops
		SET state = ?,
		    session_id = ?,
		    session_db = ?,
		    journal_dir = ?,
		    claim_seq = ?,
		    active_turn_key = ?,
		    claimed_signal_seq = ?,
		    updated_at = ?
		WHERE id = ? AND state = ?`,
		LoopStateActive, sessionID, sessionDB, journalDir, nextClaimSeq, turnKey, claimedSignalSeq, nowStr,
		loop.ID, prevState,
	)
	if err != nil {
		return DurableLoop{}, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return DurableLoop{}, false, err
	}
	if n == 0 {
		return DurableLoop{}, false, nil
	}

	loop.State = LoopStateActive
	loop.SessionID = sessionID
	loop.SessionDB = sessionDB
	loop.JournalDir = journalDir
	loop.ClaimSeq = nextClaimSeq
	loop.ActiveTurnKey = turnKey
	loop.ClaimedSignalSeq = claimedSignalSeq
	loop.UpdatedAt = nowStr

	if err := tx.Commit(); err != nil {
		return DurableLoop{}, false, err
	}
	return loop, true, nil
}

// CompleteLoopTick atomically settles an active loop tick guarded by
// active_turn_key so stale workers or paused/deleted loops cannot overwrite
// newer state. When clearSignal is true, signal_pending and
// pending_signal_payload are cleared only if no newer signal arrived mid-tick
// (signal_seq == claimed_signal_seq).
func (s *Store) CompleteLoopTick(
	ctx context.Context,
	id, activeTurnKey, nextState, nextRunAt, verifyOutput, lastErr string,
	clearSignal bool,
	incrementRunCount bool,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !isValidLoopState(nextState) {
		return false, fmt.Errorf("daemon: invalid next loop state %q", nextState)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now().UTC())
	runInc := 0
	if incrementRunCount {
		runInc = 1
	}
	clearFlag := boolToInt(clearSignal)
	res, err := s.db.ExecContext(ctx, `
		UPDATE durable_loops
		SET state = ?,
		    next_run_at = ?,
		    last_run_at = CASE WHEN ? <> 0 THEN ? ELSE last_run_at END,
		    run_count = run_count + ?,
		    last_verify_output = ?,
		    last_error = ?,
		    active_turn_key = '',
		    signal_pending = CASE
		        WHEN ? <> 0 AND signal_seq = claimed_signal_seq THEN 0
		        ELSE signal_pending
		    END,
		    pending_signal_payload = CASE
		        WHEN ? <> 0 AND signal_seq = claimed_signal_seq THEN ''
		        ELSE pending_signal_payload
		    END,
		    claimed_signal_seq = 0,
		    updated_at = ?
		WHERE id = ? AND state = ? AND active_turn_key = ?`,
		nextState, nextRunAt, runInc, now, runInc, verifyOutput, lastErr,
		clearFlag, clearFlag, now,
		id, LoopStateActive, activeTurnKey,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// MarkLoopNeedsAttention atomically moves an active loop into needs_attention
// guarded by active_turn_key.
func (s *Store) MarkLoopNeedsAttention(ctx context.Context, id, activeTurnKey, lastErr string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now().UTC())
	res, err := s.db.ExecContext(ctx, `
		UPDATE durable_loops
		SET state = ?, last_error = ?, active_turn_key = '', claimed_signal_seq = 0, updated_at = ?
		WHERE id = ? AND state = ? AND active_turn_key = ?`,
		LoopStateNeedsAttention, lastErr, now, id, LoopStateActive, activeTurnKey,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// RecordLoopSignal atomically deduplicates an optional idempotency key in
// webhook_deliveries and marks the loop as having a pending signal ready for
// wakeup on the next TickLoops pass.
func (s *Store) RecordLoopSignal(
	ctx context.Context,
	loopID, idempotencyKey, payload string,
) (accepted bool, duplicate bool, loop DurableLoop, err error) {
	if err := ctx.Err(); err != nil {
		return false, false, DurableLoop{}, err
	}
	if len(payload) > MaxLoopPayloadBytes {
		return false, false, DurableLoop{}, fmt.Errorf("%w: %d > %d", ErrLoopPayloadTooLarge, len(payload), MaxLoopPayloadBytes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, DurableLoop{}, err
	}
	defer rollbackTx(tx, "RecordLoopSignal")

	loop, err = scanDurableLoop(tx.QueryRowContext(ctx, `SELECT `+durableLoopCols+` FROM durable_loops WHERE id = ?`, loopID))
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, DurableLoop{}, fmt.Errorf("%w: %s", ErrLoopNotFound, loopID)
	}
	if err != nil {
		return false, false, DurableLoop{}, err
	}
	if IsTerminalLoopState(loop.State) {
		return false, false, loop, fmt.Errorf("%w: loop %q is %s", ErrLoopTerminal, loopID, loop.State)
	}
	if loop.State == LoopStatePaused {
		return false, false, loop, fmt.Errorf("%w: loop %q is paused", ErrLoopPaused, loopID)
	}
	if loop.State == LoopStateNeedsAttention {
		return false, false, loop, fmt.Errorf("%w: loop %q needs attention", ErrLoopInvalidState, loopID)
	}

	nowStr := formatTS(time.Now().UTC())
	key := strings.TrimSpace(idempotencyKey)
	if key != "" {
		res, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO webhook_deliveries (loop_id, idempotency_key, received_at)
			VALUES (?, ?, ?)`,
			loopID, key, nowStr,
		)
		if err != nil {
			return false, false, DurableLoop{}, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return false, false, DurableLoop{}, err
		}
		if n == 0 {
			if err := tx.Commit(); err != nil {
				return false, false, DurableLoop{}, err
			}
			return false, true, loop, nil
		}
	}

	nextSeq := loop.SignalSeq + 1
	if _, err := tx.ExecContext(ctx, `
		UPDATE durable_loops
		SET signal_pending = 1,
		    signal_seq = ?,
		    pending_signal_payload = ?,
		    updated_at = ?
		WHERE id = ?`,
		nextSeq, payload, nowStr, loopID,
	); err != nil {
		return false, false, DurableLoop{}, err
	}

	loop.SignalPending = true
	loop.SignalSeq = nextSeq
	loop.PendingSignalPayload = payload
	loop.UpdatedAt = nowStr

	if err := tx.Commit(); err != nil {
		return false, false, DurableLoop{}, err
	}
	return true, false, loop, nil
}
