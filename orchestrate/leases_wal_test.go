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
