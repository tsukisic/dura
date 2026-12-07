package orchestrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	_ "modernc.org/sqlite"
)

func querySubagentsDocStats(t *testing.T, dbPath string) (rowCount int, maxRevision int64) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRow(`
		SELECT count(*), coalesce(max(d.revision), 0)
		FROM document_records r
		JOIN documents d ON d.document_id = r.id
		WHERE r.key = ? AND r.retired_at IS NULL
	`, subagentsDocKey).Scan(&rowCount, &maxRevision); err != nil {
		t.Fatal(err)
	}
	return rowCount, maxRevision
}

func TestSubagentsDocumentHistorySnapshotAndNoWriteWithoutSubagents(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")

	if SubagentsDocument.History != durable.HistorySnapshot {
		t.Fatalf("SubagentsDocument.History = %q, want %q", SubagentsDocument.History, durable.HistorySnapshot)
	}

	prov := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return stopTextReply("done"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov,
		Model:      "mock",
		WorkDir:    canonWork,
		ParentMode: "host",
		MaxDepth:   1,
	})

	parentJournal, err := filejournal.Open(canonWork, filepath.Join(t.TempDir(), "parent-journal"))
	if err != nil {
		t.Fatal(err)
	}
	rawTools, err := codingtools.New(canonWork, []string{"read", "write", "edit", "bash"})
	if err != nil {
		t.Fatal(err)
	}
	wrappedTools := WrapParentTools(filejournal.Wrap(rawTools, parentJournal), mgr, canonWork)
	byName := make(map[string]agent.Tool, len(wrappedTools))
	for _, tl := range wrappedTools {
		byName[tl.Spec().Name] = tl
	}

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(wrappedTools, mgr.Tools()...),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. With zero subagents, repeated bash/write/edit (including Prepare+Execute+Cleanup)
	// MUST NOT write dura.subagents to SQLite at all.
	writeTool := byName["write"]
	editTool := byName["edit"]
	bashTool := byName["bash"]
	writeRec := writeTool.(containedTool).ToolRecovery()
	editRec := editTool.(containedTool).ToolRecovery()

	for i := 0; i < 5; i++ {
		if _, err := bashTool.Execute(ctx, json.RawMessage(`{"command":"echo ok"}`), nil); err != nil {
			t.Fatalf("bash iter %d: %v", i, err)
		}
		writeArgs := json.RawMessage(`{"path":"notes.txt","content":"line1\n"}`)
		snapRef, err := writeRec.Prepare(ctx, "w-key", writeArgs)
		if err != nil {
			t.Fatalf("write Prepare iter %d: %v", i, err)
		}
		if _, err := writeTool.Execute(ctx, writeArgs, nil); err != nil {
			t.Fatalf("write Execute iter %d: %v", i, err)
		}
		writeRec.Cleanup(ctx, snapRef)

		editArgs := json.RawMessage(`{"path":"notes.txt","edits":[{"oldText":"line1","newText":"line2"}]}`)
		editSnap, err := editRec.Prepare(ctx, "e-key", editArgs)
		if err != nil {
			t.Fatalf("edit Prepare iter %d: %v", i, err)
		}
		if _, err := editTool.Execute(ctx, editArgs, nil); err != nil {
			t.Fatalf("edit Execute iter %d: %v", i, err)
		}
		editRec.Cleanup(ctx, editSnap)
	}

	rows, maxRev := querySubagentsDocStats(t, dbPath)
	if rows != 0 || maxRev != 0 {
		t.Fatalf("expected zero dura.subagents writes without subagents, got rows=%d maxRevision=%d", rows, maxRev)
	}

	// 2. Spawn and complete two subagents -> multiple revisions written, yet HistorySnapshot
	// retains ONLY 1 row in documents table.
	spawnTool := mgr.spawnTool(callerScope{})
	for i, id := range []string{"ro-1", "ro-2"} {
		args, _ := json.Marshal(map[string]any{
			"id":     id,
			"prompt": "quick check",
			"mode":   "readonly",
			"wait":   false,
		})
		if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
			TaskID:    durable.TaskID(10 + i),
			Arguments: args,
		}); err != nil {
			t.Fatalf("spawn %s: %v", id, err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := mgr.Inspect(ctx, "")
		if err == nil && len(list) == 2 && !list[0].Running && !list[1].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	rowsAfterSubagents, revAfterSubagents := querySubagentsDocStats(t, dbPath)
	if rowsAfterSubagents != 1 {
		t.Fatalf("HistorySnapshot must keep exactly 1 stored row for dura.subagents, got %d (maxRev=%d)", rowsAfterSubagents, revAfterSubagents)
	}
	if revAfterSubagents < 2 {
		t.Fatalf("expected multiple revisions after spawning/completing 2 subagents, got maxRev=%d", revAfterSubagents)
	}

	// 3. Once all subagents are inactive (Running == false), further root bash/write
	// calls MUST NOT advance dura.subagents revision.
	for i := 0; i < 5; i++ {
		if _, err := bashTool.Execute(ctx, json.RawMessage(`{"command":"echo idle"}`), nil); err != nil {
			t.Fatalf("post-subagent bash iter %d: %v", i, err)
		}
		writeArgs := json.RawMessage(`{"path":"notes.txt","content":"after\n"}`)
		snapRef, err := writeRec.Prepare(ctx, "w-after", writeArgs)
		if err != nil {
			t.Fatalf("post-subagent write Prepare iter %d: %v", i, err)
		}
		if _, err := writeTool.Execute(ctx, writeArgs, nil); err != nil {
			t.Fatalf("post-subagent write Execute iter %d: %v", i, err)
		}
		writeRec.Cleanup(ctx, snapRef)
	}

	rowsFinal, revFinal := querySubagentsDocStats(t, dbPath)
	if rowsFinal != 1 || revFinal != revAfterSubagents {
		t.Fatalf("expected no dura.subagents revision growth when all subagents are inactive: got rows=%d rev=%d, want rows=1 rev=%d",
			rowsFinal, revFinal, revAfterSubagents)
	}
}

func TestInMemoryRootIntentLeaseBlocksOverlapAndMaterializesOnDisjointSpawn(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dirA := filepath.Join(canonWork, "dirA")
	dirB := filepath.Join(canonWork, "dirB")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	dbPath := filepath.Join(t.TempDir(), "materialize.sqlite")

	childEntered := make(chan struct{})
	childRelease := make(chan struct{})
	prov := providerFunc(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if agent.IdentityFromContext(callCtx).AgentID == "worker-b" {
			close(childEntered)
			<-childRelease
			return stopTextReply("worker-b done"), nil
		}
		return stopTextReply("ok"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov,
		Model:      "mock",
		WorkDir:    canonWork,
		ParentMode: "host",
		MaxDepth:   1,
	})

	parentJournal, err := filejournal.Open(canonWork, filepath.Join(t.TempDir(), "parent-journal"))
	if err != nil {
		t.Fatal(err)
	}
	rawTools, err := codingtools.New(canonWork, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	wrappedTools := WrapParentTools(filejournal.Wrap(rawTools, parentJournal), mgr, canonWork)
	writeRec := wrappedTools[0].(containedTool).ToolRecovery()

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(wrappedTools, mgr.Tools()...),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Root prepares a FileJournal write on dirA/file.txt with NO active subagents -> zero SQLite writes.
	snapRef, err := writeRec.Prepare(ctx, "k-intent", json.RawMessage(`{"path":"dirA/file.txt","content":"v1"}`))
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	rows, maxRev := querySubagentsDocStats(t, dbPath)
	if rows != 0 || maxRev != 0 {
		t.Fatalf("expected 0 SQLite writes on Prepare without subagents, got rows=%d rev=%d", rows, maxRev)
	}

	// Concurrent host subagent spawn on overlapping dirA MUST be rejected by the in-memory root intent lease!
	spawnTool := mgr.spawnTool(callerScope{})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    100,
		Arguments: json.RawMessage(`{"id":"conflict-a","prompt":"nope","mode":"host","work_dir":"dirA"}`),
	}); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected ErrWriteLeaseConflict for overlapping spawn on dirA, got %v", err)
	}

	// Concurrent host subagent spawn on disjoint dirB succeeds AND atomically materializes
	// the unsettled $root-intent:<snapRef> lease into SQLite state.WriteLeases!
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    101,
		Arguments: json.RawMessage(`{"id":"worker-b","prompt":"run","mode":"host","work_dir":"dirB","wait":false}`),
	}); err != nil {
		t.Fatalf("disjoint spawn on dirB failed: %v", err)
	}
	<-childEntered

	intentKey := rootIntentLeaseKey(snapRef)
	var persistedHasIntent bool
	if err := s.SubagentHost().Transaction(ctx, func(tx durablesession.SubagentTx) error {
		st, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		_, persistedHasIntent = st.WriteLeases[intentKey]
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !persistedHasIntent {
		t.Fatalf("expected %q to be materialized into SQLite state.WriteLeases on concurrent disjoint spawn", intentKey)
	}

	// Cleanup releases the materialized $root-intent lease from SQLite!
	writeRec.Cleanup(ctx, snapRef)
	if err := s.SubagentHost().Transaction(ctx, func(tx durablesession.SubagentTx) error {
		st, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if _, stillThere := st.WriteLeases[intentKey]; stillThere {
			t.Fatalf("expected %q to be removed from SQLite after Cleanup", intentKey)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	close(childRelease)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := mgr.Inspect(ctx, "worker-b")
		if err == nil && len(list) == 1 && !list[0].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestRestartRebuildsUnmaterializedRootIntentLeaseBeforeRecover(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dirA := filepath.Join(canonWork, "dirA")
	dirB := filepath.Join(canonWork, "dirB")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	dbPath := filepath.Join(t.TempDir(), "restart-intent.sqlite")
	journalDir := filepath.Join(t.TempDir(), "parent-journal")

	prov := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return stopTextReply("ok"), nil
	})

	// Phase 1: root prepares a write on dirA/file.txt with zero subagents -> in-memory lease only.
	mgr1 := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov,
		Model:      "mock",
		WorkDir:    canonWork,
		ParentMode: "host",
		MaxDepth:   1,
	})
	journal1, err := filejournal.Open(canonWork, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	rawTools1, err := codingtools.New(canonWork, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped1 := WrapParentTools(filejournal.Wrap(rawTools1, journal1), mgr1, canonWork)
	writeRec1 := wrapped1[0].(containedTool).ToolRecovery()

	s1, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(wrapped1, mgr1.Tools()...),
	}, mgr1.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	writeArgs := json.RawMessage(`{"path":"dirA/file.txt","content":"v1"}`)
	snapRef, err := writeRec1.Prepare(ctx, "k-crash", writeArgs)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	// Verify dura.subagents was never written on the no-subagent fast path.
	if rows, rev := querySubagentsDocStats(t, dbPath); rows != 0 || rev != 0 {
		t.Fatalf("expected 0 dura.subagents writes before crash, got rows=%d rev=%d", rows, rev)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate crash after durable recorded the unsettled ReplayContained intent row in tools.
	sqlDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec(`
		INSERT INTO tasks (id, request_key, kind, version, input, status, phase, background)
		VALUES (9001, 'turn-crash', 'dura.conversation.generate', 1, X'7B7D', 'running', 'tools', 0)
	`); err != nil {
		sqlDB.Close()
		t.Fatalf("insert synthetic task: %v", err)
	}
	if _, err := sqlDB.Exec(`
		INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status, snapshot_ref)
		VALUES (9001, 'k-crash', 'intent-crash-1', 'write', ?, 'contained', 'intent', ?)
	`, []byte(writeArgs), snapRef); err != nil {
		sqlDB.Close()
		t.Fatalf("insert synthetic unsettled intent: %v", err)
	}
	if err := sqlDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 2: fresh process/TreeManager reopens dbPath. OnOpen (AttachSession -> reconcileRootLeases)
	// MUST rebuild in-memory lease protection BEFORE root Recover runs, still with zero SQLite writes.
	childEntered := make(chan struct{})
	childRelease := make(chan struct{})
	prov2 := providerFunc(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if agent.IdentityFromContext(callCtx).AgentID == "worker-b" {
			close(childEntered)
			<-childRelease
			return stopTextReply("worker-b done"), nil
		}
		return stopTextReply("ok"), nil
	})
	mgr2 := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov2,
		Model:      "mock",
		WorkDir:    canonWork,
		ParentMode: "host",
		MaxDepth:   1,
	})
	journal2, err := filejournal.Open(canonWork, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	rawTools2, err := codingtools.New(canonWork, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped2 := WrapParentTools(filejournal.Wrap(rawTools2, journal2), mgr2, canonWork)
	writeRec2 := wrapped2[0].(containedTool).ToolRecovery()

	s2, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov2,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(wrapped2, mgr2.Tools()...),
	}, mgr2.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	// Still zero dura.subagents SQLite writes on reopen.
	if rows, rev := querySubagentsDocStats(t, dbPath); rows != 0 || rev != 0 {
		t.Fatalf("expected 0 dura.subagents writes after reopen, got rows=%d rev=%d", rows, rev)
	}

	// BEFORE calling root Recover, overlapping AcquireWriteLease AND overlapping spawn_subagent
	// on dirA MUST both be rejected!
	if _, err := mgr2.AcquireWriteLease(ctx, "intruder", dirA); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("AcquireWriteLease(dirA) before Recover = %v, want ErrWriteLeaseConflict", err)
	}
	spawnTool2 := mgr2.spawnTool(callerScope{})
	if _, err := spawnTool2.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    200,
		Arguments: json.RawMessage(`{"id":"conflict-a","prompt":"nope","mode":"host","work_dir":"dirA"}`),
	}); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("spawn_subagent(dirA) before Recover = %v, want ErrWriteLeaseConflict", err)
	}

	// Disjoint spawn on dirB succeeds and materializes the restored root intent lease into SQLite.
	if _, err := spawnTool2.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    201,
		Arguments: json.RawMessage(`{"id":"worker-b","prompt":"run","mode":"host","work_dir":"dirB","wait":false}`),
	}); err != nil {
		t.Fatalf("disjoint spawn on dirB failed: %v", err)
	}
	<-childEntered

	intentKey := rootIntentLeaseKey(snapRef)
	var persisted bool
	if err := s2.SubagentHost().Transaction(ctx, func(tx durablesession.SubagentTx) error {
		st, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		_, persisted = st.WriteLeases[intentKey]
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !persisted {
		t.Fatalf("expected restored intent lease %q to materialize into SQLite on disjoint spawn", intentKey)
	}

	writeRec2.Cleanup(ctx, snapRef)
	close(childRelease)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := mgr2.Inspect(ctx, "worker-b")
		if err == nil && len(list) == 1 && !list[0].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestCancelledPersistenceTransactionPreservesInMemoryRootIntentLease(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dirA := filepath.Join(canonWork, "dirA")
	dirB := filepath.Join(canonWork, "dirB")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	dbPath := filepath.Join(t.TempDir(), "rollback-lease.sqlite")

	roEntered := make(chan struct{})
	roRelease := make(chan struct{})
	prov := providerFunc(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if agent.IdentityFromContext(callCtx).AgentID == "ro-1" {
			close(roEntered)
			<-roRelease
			return stopTextReply("ro done"), nil
		}
		return stopTextReply("ok"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov,
		Model:      "mock",
		WorkDir:    canonWork,
		ParentMode: "host",
		MaxDepth:   1,
	})
	parentJournal, err := filejournal.Open(canonWork, filepath.Join(t.TempDir(), "parent-journal"))
	if err != nil {
		t.Fatal(err)
	}
	rawTools, err := codingtools.New(canonWork, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped := WrapParentTools(filejournal.Wrap(rawTools, parentJournal), mgr, canonWork)
	writeRec := wrapped[0].(containedTool).ToolRecovery()

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(wrapped, mgr.Tools()...),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Prepare puts $root-intent:<snapRef> in memory (0 subagents).
	snapRef, err := writeRec.Prepare(ctx, "k-rollback", json.RawMessage(`{"path":"dirA/file.txt","content":"v1"}`))
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	intentKey := rootIntentLeaseKey(snapRef)

	// 2. Spawn a read-only subagent so hasActiveSubagentOrLease(state) becomes true
	//    while $root-intent:<snapRef> is still only in memory.
	spawnTool := mgr.spawnTool(callerScope{})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    300,
		Arguments: json.RawMessage(`{"id":"ro-1","prompt":"inspect","mode":"readonly","wait":false}`),
	}); err != nil {
		t.Fatalf("spawn ro-1: %v", err)
	}
	<-roEntered

	// 3. Cancel context AFTER the transaction callback succeeds and BEFORE SQLite commits.
	//    The SQLite transaction rolls back, yet the pre-existing in-memory lease MUST stay intact.
	txCtx, cancel := context.WithCancel(ctx)
	mgr.testAfterLeaseTxCallback = cancel
	err = mgr.acquirePersistentRootLease(txCtx, intentKey, filepath.Join(dirA, "file.txt"))
	mgr.testAfterLeaseTxCallback = nil
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on post-callback rollback, got %v", err)
	}

	// Overlapping writer on dirA MUST STILL be rejected!
	if _, err := mgr.AcquireWriteLease(ctx, "intruder", dirA); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("overlapping AcquireWriteLease after rollback = %v, want ErrWriteLeaseConflict", err)
	}

	// 4. Reverse direction: disjoint non-root AcquireWriteLease stages $root-intent:<snapRef>
	//    into SQLite, then rolls back on post-callback cancellation -> memory lease stays intact.
	txCtx2, cancel2 := context.WithCancel(ctx)
	mgr.testAfterLeaseTxCallback = cancel2
	_, err = mgr.AcquireWriteLease(txCtx2, "worker-b", dirB)
	mgr.testAfterLeaseTxCallback = nil
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on non-root AcquireWriteLease rollback, got %v", err)
	}
	if _, err := mgr.AcquireWriteLease(ctx, "intruder-2", dirA); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("overlapping AcquireWriteLease after staging rollback = %v, want ErrWriteLeaseConflict", err)
	}

	// Cleanup releases cleanly and allows subsequent dirA writers.
	writeRec.Cleanup(ctx, snapRef)
	lk, err := mgr.AcquireWriteLease(ctx, "after-cleanup", dirA)
	if err != nil {
		t.Fatalf("AcquireWriteLease after Cleanup failed: %v", err)
	}
	if err := mgr.ReleaseWriteLease(ctx, lk); err != nil {
		t.Fatalf("ReleaseWriteLease: %v", err)
	}

	close(roRelease)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := mgr.Inspect(ctx, "ro-1")
		if err == nil && len(list) == 1 && !list[0].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
}
