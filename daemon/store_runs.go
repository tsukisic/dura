package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/internal/policy"
)

const supervisedRunCols = `
	session_id, session_db, journal_dir, cwd, source, state, reason,
	incident_seq, acknowledged_intents_json, model, thinking_level, approval_mode,
	active_exec_mode, active_sandbox_policy_json,
	pending_exec_mode, pending_sandbox_policy_json,
	policy_snapshot_version, active_policy_json, pending_policy_json,
	interrupted_policy, interrupted_tools_json,
	base_turn_key, active_attempt_key, attempt_count, next_retry_at,
	ephemeral_mcp_bound, last_error, created_at, updated_at`

func parseOptionalInterruptedPolicy(raw InterruptedRecoveryPolicy) (InterruptedRecoveryPolicy, bool, error) {
	if strings.TrimSpace(string(raw)) == "" {
		return "", false, nil
	}
	parsed, err := ParseInterruptedRecoveryPolicy(string(raw))
	if err != nil {
		return "", false, err
	}
	return parsed, true, nil
}

func marshalInterruptedTools(tools []InterruptedToolSummary) (string, error) {
	if len(tools) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(tools)
	if err != nil {
		return "", fmt.Errorf("daemon: marshal interrupted tools: %w", err)
	}
	return string(raw), nil
}

func unmarshalInterruptedTools(raw string) ([]InterruptedToolSummary, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return nil, nil
	}
	var out []InterruptedToolSummary
	if err := json.Unmarshal([]byte(trimmed), &out); err != nil {
		return nil, fmt.Errorf("daemon: decode interrupted_tools_json: %w", err)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func scanSupervisedRun(row interface{ Scan(...any) error }) (SupervisedRun, error) {
	var (
		r                    SupervisedRun
		interruptedPolicy    string
		interruptedToolsJSON string
		eph                  int
	)
	err := row.Scan(
		&r.SessionID, &r.SessionDB, &r.JournalDir, &r.CWD, &r.Source, &r.State, &r.Reason,
		&r.IncidentSeq, &r.AcknowledgedIntentsJSON, &r.Model, &r.ThinkingLevel, &r.ApprovalMode,
		&r.ActiveExecMode, &r.ActiveSandboxPolicyJSON,
		&r.PendingExecMode, &r.PendingSandboxPolicyJSON,
		&r.PolicySnapshotVersion, &r.ActivePolicyJSON, &r.PendingPolicyJSON,
		&interruptedPolicy, &interruptedToolsJSON,
		&r.BaseTurnKey, &r.ActiveAttemptKey, &r.AttemptCount, &r.NextRetryAt,
		&eph, &r.LastError, &r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		return r, err
	}
	r.InterruptedPolicy = InterruptedRecoveryPolicy(interruptedPolicy)
	tools, err := unmarshalInterruptedTools(interruptedToolsJSON)
	if err != nil {
		return r, err
	}
	r.InterruptedTools = tools
	r.EphemeralMCPBound = eph != 0
	return r, nil
}

// UpsertSupervisedRun inserts or updates a supervised_runs row.
func (s *Store) UpsertSupervisedRun(ctx context.Context, r SupervisedRun) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := formatTS(time.Now())
	if strings.TrimSpace(r.CWD) != "" {
		r.CWD = NormalizeSessionCWD(r.CWD)
	}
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
	interruptedPolicy, explicitInterruptedPolicy, err := parseOptionalInterruptedPolicy(r.InterruptedPolicy)
	if err != nil {
		return fmt.Errorf("daemon: invalid interrupted_policy %q: %w", r.InterruptedPolicy, err)
	}
	toolsJSON, err := marshalInterruptedTools(r.InterruptedTools)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO supervised_runs (
			session_id, session_db, journal_dir, cwd, source, state, reason,
			incident_seq, acknowledged_intents_json, model, thinking_level, approval_mode,
			active_exec_mode, active_sandbox_policy_json,
			pending_exec_mode, pending_sandbox_policy_json,
			policy_snapshot_version, active_policy_json, pending_policy_json,
			interrupted_policy, interrupted_tools_json,
			base_turn_key, active_attempt_key, attempt_count, next_retry_at,
			ephemeral_mcp_bound, last_error, created_at, updated_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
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
			interrupted_policy = CASE WHEN ? <> 0 THEN excluded.interrupted_policy ELSE supervised_runs.interrupted_policy END,
			interrupted_tools_json = CASE
				WHEN excluded.state <> 'needs_attention' THEN '[]'
				WHEN excluded.interrupted_tools_json <> '[]' THEN excluded.interrupted_tools_json
				ELSE supervised_runs.interrupted_tools_json
			END,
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
		string(interruptedPolicy), toolsJSON,
		r.BaseTurnKey, r.ActiveAttemptKey, r.AttemptCount, r.NextRetryAt,
		boolToInt(r.EphemeralMCPBound), r.LastError, r.CreatedAt, r.UpdatedAt,
		boolToInt(explicitApproval), boolToInt(explicitInterruptedPolicy),
	)
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
	s.markRunsMutatedLocked()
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
	if err == nil {
		s.markRunsMutatedLocked()
	}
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
		SET state = ?, reason = '', interrupted_tools_json = '[]', base_turn_key = ?, active_attempt_key = ?,
		    attempt_count = CASE WHEN base_turn_key <> ? THEN 0 ELSE attempt_count END,
		    next_retry_at = '', last_error = '', ephemeral_mcp_bound = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateActive, baseTurnKey, activeAttemptKey, baseTurnKey, boolToInt(ephemeralMCP), formatTS(time.Now()), sessionID,
	)
	if err == nil {
		s.markRunsMutatedLocked()
	}
	return err
}

// TransitionParked records that a run is waiting on a durable checkpoint. It
// is not terminal: the supervisor re-checks it once nextWakeAt passes.
func (s *Store) TransitionParked(ctx context.Context, sessionID, reason string, nextWakeAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, interrupted_tools_json = '[]', next_retry_at = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateParked, reason, formatTS(nextWakeAt), formatTS(time.Now()), sessionID,
	)
	if err == nil {
		s.markRunsMutatedLocked()
	}
	return err
}

// TransitionTerminal moves a supervised run to a terminal state (completed/failed/canceled/idle).
func (s *Store) TransitionTerminal(ctx context.Context, sessionID, state, reason, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, interrupted_tools_json = '[]', next_retry_at = '', last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		state, reason, errMsg, formatTS(time.Now()), sessionID,
	)
	if err == nil {
		s.markRunsMutatedLocked()
	}
	return err
}

// TransitionNeedsAttention atomically increments incident_seq and sets
// state = 'needs_attention' on supervised_runs in a single SQLite transaction.
// If the run is already in needs_attention with the same reason, it is
// idempotent and updates last_error/updated_at without bumping incident_seq again.
func (s *Store) TransitionNeedsAttention(
	ctx context.Context,
	sessionID, reason, lastErr string,
	interruptedTools ...InterruptedToolSummary,
) (incidentSeq int, transitioned bool, err error) {
	toolsJSON, err := marshalInterruptedTools(interruptedTools)
	if err != nil {
		return 0, false, err
	}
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
		if _, err := tx.ExecContext(ctx, `UPDATE supervised_runs SET interrupted_tools_json = ?, last_error = ?, updated_at = ? WHERE session_id = ?`, toolsJSON, lastErr, now, sessionID); err != nil {
			return 0, false, err
		}
		if err := tx.Commit(); err != nil {
			return 0, false, err
		}
		s.markRunsMutatedLocked()
		return incidentSeq, false, nil
	}

	nextSeq := incidentSeq + 1
	if _, err := tx.ExecContext(ctx, `
		UPDATE supervised_runs
		SET state = ?, reason = ?, incident_seq = ?, interrupted_tools_json = ?, next_retry_at = '', last_error = ?, updated_at = ?
		WHERE session_id = ?`,
		RunStateNeedsAttention, reason, nextSeq, toolsJSON, lastErr, now, sessionID,
	); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	s.markRunsMutatedLocked()
	return nextSeq, true, nil
}

// AcknowledgeIntents atomically merges intentIDs into a supervised run's
// acknowledged_intents_json without altering its state.
func (s *Store) AcknowledgeIntents(ctx context.Context, sessionID string, intentIDs []string) (string, error) {
	if len(intentIDs) == 0 {
		return "[]", nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var existingJSON string
	if err := tx.QueryRowContext(ctx, `SELECT acknowledged_intents_json FROM supervised_runs WHERE session_id = ?`, sessionID).Scan(&existingJSON); err != nil {
		return "", err
	}
	ack := (SupervisedRun{AcknowledgedIntentsJSON: existingJSON}).AcknowledgedIntentSet()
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
		return "", err
	}
	updatedJSON := string(ackBytes)
	if _, err := tx.ExecContext(ctx, `
		UPDATE supervised_runs
		SET acknowledged_intents_json = ?, updated_at = ?
		WHERE session_id = ?`,
		updatedJSON, formatTS(time.Now()), sessionID,
	); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	s.markRunsMutatedLocked()
	return updatedJSON, nil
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
		SET state = ?, reason = '', interrupted_tools_json = '[]', acknowledged_intents_json = ?, attempt_count = ?, next_retry_at = ?, last_error = '', updated_at = ?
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
	s.markRunsMutatedLocked()
	return updated, nil
}
