package daemon_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	_ "modernc.org/sqlite"
)

func TestStoreUpsertSupervisedRunApprovalMode(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "daemon.db")

	store, err := daemon.OpenStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}()

	// 1. Upsert persists explicit "external".
	run := daemon.SupervisedRun{
		SessionID:      "sess-ext",
		SessionDB:      filepath.Join(t.TempDir(), "sess-ext.sqlite"),
		CWD:            t.TempDir(),
		Source:         "acp",
		State:          daemon.RunStateIdle,
		ApprovalMode:   "external",
		ActiveExecMode: "workspace-write",
	}
	if err := store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatalf("UpsertSupervisedRun external: %v", err)
	}
	got, ok, err := store.GetSupervisedRun(ctx, "sess-ext")
	if err != nil || !ok || got.ApprovalMode != "external" {
		t.Fatalf("after insert external: got=%+v ok=%v err=%v", got, ok, err)
	}

	// 2. Subsequent Upsert with empty ApprovalMode MUST preserve existing "external".
	run.ApprovalMode = ""
	run.State = daemon.RunStateActive
	if err := store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatalf("UpsertSupervisedRun preserve: %v", err)
	}
	got, ok, err = store.GetSupervisedRun(ctx, "sess-ext")
	if err != nil || !ok || got.ApprovalMode != "external" || got.State != daemon.RunStateActive {
		t.Fatalf("after empty upsert: got=%+v ok=%v err=%v", got, ok, err)
	}

	// 3. Explicit update to "ask" updates approval_mode.
	run.ApprovalMode = "ask"
	if err := store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatalf("UpsertSupervisedRun ask: %v", err)
	}
	got, ok, err = store.GetSupervisedRun(ctx, "sess-ext")
	if err != nil || !ok || got.ApprovalMode != "ask" {
		t.Fatalf("after update ask: got=%+v ok=%v err=%v", got, ok, err)
	}

	// 4. New row with empty ApprovalMode defaults to "auto".
	autoRun := daemon.SupervisedRun{
		SessionID:      "sess-default",
		SessionDB:      filepath.Join(t.TempDir(), "sess-default.sqlite"),
		CWD:            t.TempDir(),
		Source:         "queue",
		State:          daemon.RunStateIdle,
		ActiveExecMode: "workspace-write",
	}
	if err := store.UpsertSupervisedRun(ctx, autoRun); err != nil {
		t.Fatalf("UpsertSupervisedRun default: %v", err)
	}
	gotAuto, ok, err := store.GetSupervisedRun(ctx, "sess-default")
	if err != nil || !ok || gotAuto.ApprovalMode != "auto" {
		t.Fatalf("default approval_mode = %q, ok=%v err=%v", gotAuto.ApprovalMode, ok, err)
	}

	// 5. Invalid approval mode is rejected.
	badRun := autoRun
	badRun.SessionID = "sess-bad"
	badRun.SessionDB = filepath.Join(t.TempDir(), "sess-bad.sqlite")
	badRun.ApprovalMode = "invalid"
	if err := store.UpsertSupervisedRun(ctx, badRun); err == nil {
		t.Fatal("expected invalid approval_mode to fail")
	}
}

func TestStoreLegacyDaemonDBMigrationRebuildsApprovalCheck(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "legacy-daemon.db")

	// Manually construct a legacy daemon.db whose supervised_runs table had
	// columns appended via ALTER TABLE ADD COLUMN (shifting physical column order
	// relative to the current CREATE TABLE DDL) and a legacy CHECK constraint
	// allowing ONLY ('auto', 'ask').
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	legacyStmts := []string{
		`CREATE TABLE supervised_runs (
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
			active_exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
			active_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			pending_exec_mode TEXT NOT NULL DEFAULT '',
			pending_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			base_turn_key TEXT NOT NULL DEFAULT '',
			active_attempt_key TEXT NOT NULL DEFAULT '',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			next_retry_at TEXT NOT NULL DEFAULT '',
			ephemeral_mcp_bound INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		// Shifted physical column order via historical ALTER TABLE ADD COLUMN:
		`ALTER TABLE supervised_runs ADD COLUMN policy_snapshot_version INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE supervised_runs ADD COLUMN active_policy_json TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE supervised_runs ADD COLUMN pending_policy_json TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE supervised_runs ADD COLUMN approval_mode TEXT NOT NULL DEFAULT 'auto' CHECK (approval_mode IN ('auto', 'ask'))`,
		// Seed legacy rows with populated fields across shifted columns.
		`INSERT INTO supervised_runs (
			session_id, session_db, journal_dir, cwd, source, state, reason,
			incident_seq, acknowledged_intents_json, model, thinking_level,
			active_exec_mode, active_sandbox_policy_json, pending_exec_mode, pending_sandbox_policy_json,
			base_turn_key, active_attempt_key, attempt_count, next_retry_at,
			ephemeral_mcp_bound, last_error, created_at, updated_at,
			policy_snapshot_version, active_policy_json, pending_policy_json, approval_mode
		) VALUES (
			'legacy-ask', '/tmp/legacy-ask.sqlite', '/tmp/j1', '/work/a', 'acp', 'parked', 'acp_client_required',
			3, '["i1"]', 'gpt-test', 'high',
			'workspace-write', '{"sb":1}', '', '',
			'turn-1', 'att-1', 2, '2026-12-14T00:00:00Z',
			1, 'old err', '2026-12-13T00:00:00Z', '2026-12-14T00:00:00Z',
			2, '{"version":2,"sandboxMode":"workspace-write"}', '', 'ask'
		)`,
		`INSERT INTO supervised_runs (
			session_id, session_db, journal_dir, cwd, source, state, reason,
			incident_seq, acknowledged_intents_json, model, thinking_level,
			active_exec_mode, active_sandbox_policy_json, pending_exec_mode, pending_sandbox_policy_json,
			base_turn_key, active_attempt_key, attempt_count, next_retry_at,
			ephemeral_mcp_bound, last_error, created_at, updated_at,
			policy_snapshot_version, active_policy_json, pending_policy_json, approval_mode
		) VALUES (
			'legacy-auto', '/tmp/legacy-auto.sqlite', '/tmp/j2', '/work/b', 'queue', 'completed', '',
			0, '[]', 'gpt-auto', '',
			'danger-full-access', '', '', '',
			'turn-2', 'att-2', 0, '',
			0, '', '2026-12-13T01:00:00Z', '2026-12-14T01:00:00Z',
			2, '{"version":2,"sandboxMode":"danger-full-access"}', '', 'auto'
		)`,
	}
	for _, stmt := range legacyStmts {
		if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed legacy stmt failed: %v\nSQL: %s", err, stmt)
		}
	}
	// Confirm legacy DB indeed rejects 'external' before migration.
	if _, err := rawDB.ExecContext(ctx, `UPDATE supervised_runs SET approval_mode = 'external' WHERE session_id = 'legacy-auto'`); err == nil {
		_ = rawDB.Close()
		t.Fatal("legacy CHECK constraint should reject 'external' before migration")
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	// OpenStore must losslessly rebuild supervised_runs and allow 'external'.
	store, err := daemon.OpenStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenStore on legacy DB: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	}()

	// Verify all fields of both legacy rows survived intact (no column-order scrambling!).
	gotAsk, ok, err := store.GetSupervisedRun(ctx, "legacy-ask")
	if err != nil || !ok {
		t.Fatalf("GetSupervisedRun(legacy-ask): ok=%v err=%v", ok, err)
	}
	if gotAsk.SessionDB != "/tmp/legacy-ask.sqlite" ||
		gotAsk.JournalDir != "/tmp/j1" ||
		gotAsk.CWD != "/work/a" ||
		gotAsk.Source != "acp" ||
		gotAsk.State != "parked" ||
		gotAsk.Reason != "acp_client_required" ||
		gotAsk.IncidentSeq != 3 ||
		gotAsk.AcknowledgedIntentsJSON != `["i1"]` ||
		gotAsk.Model != "gpt-test" ||
		gotAsk.ThinkingLevel != "high" ||
		gotAsk.ApprovalMode != "ask" ||
		gotAsk.ActiveExecMode != "workspace-write" ||
		gotAsk.ActiveSandboxPolicyJSON != `{"sb":1}` ||
		gotAsk.PolicySnapshotVersion != 2 ||
		gotAsk.ActivePolicyJSON != `{"version":2,"sandboxMode":"workspace-write"}` ||
		gotAsk.BaseTurnKey != "turn-1" ||
		gotAsk.ActiveAttemptKey != "att-1" ||
		gotAsk.AttemptCount != 2 ||
		!gotAsk.EphemeralMCPBound ||
		gotAsk.LastError != "old err" {
		t.Fatalf("migrated legacy-ask row corrupted: %+v", gotAsk)
	}

	gotAuto, ok, err := store.GetSupervisedRun(ctx, "legacy-auto")
	if err != nil || !ok || gotAuto.ApprovalMode != "auto" || gotAuto.ActiveExecMode != "danger-full-access" || gotAuto.PolicySnapshotVersion != 2 {
		t.Fatalf("migrated legacy-auto row corrupted: %+v ok=%v err=%v", gotAuto, ok, err)
	}

	// Now setting and inserting 'external' must succeed!
	if err := store.SetApprovalMode(ctx, "legacy-auto", "external"); err != nil {
		t.Fatalf("SetApprovalMode(external) after migration: %v", err)
	}
	gotUpdated, ok, err := store.GetSupervisedRun(ctx, "legacy-auto")
	if err != nil || !ok || gotUpdated.ApprovalMode != "external" {
		t.Fatalf("updated approval_mode = %q, ok=%v err=%v", gotUpdated.ApprovalMode, ok, err)
	}
	if err := store.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:      "new-external",
		SessionDB:      "/tmp/new-external.sqlite",
		CWD:            "/work/c",
		Source:         "acp",
		State:          daemon.RunStateIdle,
		ApprovalMode:   "external",
		ActiveExecMode: "workspace-write",
	}); err != nil {
		t.Fatalf("UpsertSupervisedRun(new-external) after migration: %v", err)
	}
}

func TestACPForkSessionInheritsApprovalMode(t *testing.T) {
	d, workDir := startSlashTestDaemon(t, echoProvider(), "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}

	// 1. Default new ACP session has approvalMode = "external" both in snapshot and daemon.db.
	newResp := mustCall(t, c, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sourceID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()
	if opt := configOption(t, newResp, "approval"); opt["currentValue"] != "external" {
		t.Fatalf("new session approval = %v, want external", opt["currentValue"])
	}
	if run, ok, err := d.Store().GetSupervisedRun(t.Context(), sourceID); err != nil || !ok || run.ApprovalMode != "external" {
		t.Fatalf("persisted new session approvalMode = %q (ok=%v err=%v), want external", run.ApprovalMode, ok, err)
	}

	// Fork while open in "external" mode -> fork inherits "external" in snapshot & daemon.db.
	forkExtResp := mustCall(t, c, "session/fork", map[string]any{"sessionId": sourceID, "cwd": workDir})
	forkExtID := forkExtResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()
	if opt := configOption(t, forkExtResp, "approval"); opt["currentValue"] != "external" {
		t.Fatalf("open fork approval = %v, want external", opt["currentValue"])
	}
	if run, ok, err := d.Store().GetSupervisedRun(t.Context(), forkExtID); err != nil || !ok || run.ApprovalMode != "external" {
		t.Fatalf("persisted open fork approvalMode = %q (ok=%v err=%v), want external", run.ApprovalMode, ok, err)
	}

	// 2. Switch source to "ask", close it, then fork from disk -> fork inherits "ask".
	mustCall(t, c, "session/set_config_option", map[string]any{"sessionId": sourceID, "configId": "approval", "value": "ask"})
	mustCall(t, c, "session/close", map[string]any{"sessionId": sourceID})

	forkAskResp := mustCall(t, c, "session/fork", map[string]any{"sessionId": sourceID, "cwd": workDir})
	forkAskID := forkAskResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()
	if opt := configOption(t, forkAskResp, "approval"); opt["currentValue"] != "ask" {
		t.Fatalf("closed fork approval = %v, want ask", opt["currentValue"])
	}
	if run, ok, err := d.Store().GetSupervisedRun(t.Context(), forkAskID); err != nil || !ok || run.ApprovalMode != "ask" {
		t.Fatalf("persisted closed fork approvalMode = %q (ok=%v err=%v), want ask", run.ApprovalMode, ok, err)
	}
}

func TestACPExternalModeTightensOnDangerFullAccessAndBashHasTwoButtons(t *testing.T) {
	var seq atomic.Int64
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			if lastRole(req) == "tool" {
				return textReply("tool: " + lastPromptText(req)), nil
			}
			id := fmt.Sprintf("tc_%d", seq.Add(1))
			switch strings.TrimSpace(lastPromptText(req)) {
			case "write":
				return toolCallReply(id, "write", map[string]any{"path": "out.txt", "content": "ok"}), nil
			case "bash":
				return toolCallReply(id, "bash", map[string]any{"command": "echo hi"}), nil
			default:
				return textReply("ok"), nil
			}
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
	newResp := mustCall(t, c, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	var (
		mu          sync.Mutex
		permOptions [][]string
	)
	c.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "session/request_permission" {
			return map[string]any{}, nil
		}
		params := frame["params"].(map[string]any)
		var ids []string
		for _, raw := range params["options"].([]any) {
			ids = append(ids, raw.(map[string]any)["optionId"].(string))
		}
		mu.Lock()
		permOptions = append(permOptions, ids)
		mu.Unlock()
		return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_always"}}, nil
	}

	// 1. In default external + workspace-write, write executes without prompting!
	if resp, _, _ := c.promptText(sessionID, "write"); resp["error"] != nil {
		t.Fatalf("write in external/workspace-write failed: %v", resp["error"])
	}
	if _, err := os.Stat(filepath.Join(workDir, "out.txt")); err != nil {
		t.Fatalf("expected out.txt written without prompt in external/workspace-write: %v", err)
	}
	mu.Lock()
	if len(permOptions) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 prompts in external/workspace-write, got %v", permOptions)
	}
	mu.Unlock()

	// 2. Switch sandbox to danger-full-access (keeping approval=external):
	//    write now prompts with 4 options, and bash prompts with ONLY 2 options (and is never remembered).
	mustCall(t, c, "session/set_mode", map[string]any{"sessionId": sessionID, "modeId": "danger-full-access"})

	if resp, _, _ := c.promptText(sessionID, "write"); resp["error"] != nil {
		t.Fatalf("write in external/danger-full-access: %v", resp["error"])
	}
	// Second write in same dir hits remembered allow_always (no prompt).
	if resp, _, _ := c.promptText(sessionID, "write"); resp["error"] != nil {
		t.Fatalf("second write: %v", resp["error"])
	}
	// First & second bash BOTH prompt with ONLY 2 options (even though handler returned allow_always!).
	if resp, _, _ := c.promptText(sessionID, "bash"); resp["error"] != nil {
		t.Fatalf("first bash: %v", resp["error"])
	}
	if resp, _, _ := c.promptText(sessionID, "bash"); resp["error"] != nil {
		t.Fatalf("second bash: %v", resp["error"])
	}

	mu.Lock()
	gotOpts := slices.Clone(permOptions)
	mu.Unlock()
	if len(gotOpts) != 3 {
		t.Fatalf("expected 3 prompts (1 write + 2 bash), got %d: %v", len(gotOpts), gotOpts)
	}
	if !slices.Equal(gotOpts[0], []string{"allow_once", "allow_always", "reject_once", "reject_always"}) {
		t.Fatalf("write options = %v, want 4 options", gotOpts[0])
	}
	for i := 1; i <= 2; i++ {
		if !slices.Equal(gotOpts[i], []string{"allow_once", "reject_once"}) {
			t.Fatalf("bash prompt %d options = %v, want 2 options [allow_once reject_once]", i, gotOpts[i])
		}
	}

	// 3. Switching sandbox mode back to workspace-write and then danger-full-access
	//    MUST clear approval memory so write prompts again!
	mustCall(t, c, "session/set_mode", map[string]any{"sessionId": sessionID, "modeId": "workspace-write"})
	mustCall(t, c, "session/set_mode", map[string]any{"sessionId": sessionID, "modeId": "danger-full-access"})
	if resp, _, _ := c.promptText(sessionID, "write"); resp["error"] != nil {
		t.Fatalf("write after sandbox roundtrip: %v", resp["error"])
	}
	mu.Lock()
	totalPrompts := len(permOptions)
	mu.Unlock()
	if totalPrompts != 4 {
		t.Fatalf("sandbox switch must clear approval memory: total prompts = %d, want 4", totalPrompts)
	}
}
