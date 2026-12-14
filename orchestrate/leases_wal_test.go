package orchestrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

func queryWriteLeaseCount(t *testing.T, dbPath string) int {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM write_leases`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSubagentsDocumentHistorySnapshotAndNoWriteWithoutSubagents(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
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
	parentJournal, err := filejournal.Open(canonWork, filepath.Join(t.TempDir(), "parent-journal"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
		Journal:           parentJournal,
	})

	rawTools, err := codingtools.New(canonWork, []string{"read", "edit", "bash"})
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

	writeTool := byName["edit"]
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
	if n := queryWriteLeaseCount(t, dbPath); n != 0 {
		t.Fatalf("expected 0 write_leases after idle root ops, got %d", n)
	}

	spawnTool := mgr.spawnTool(callerScope{})
	for i, id := range []string{"ro-1", "ro-2"} {
		args, _ := json.Marshal(map[string]any{
			"id":      id,
			"prompt":  "quick check",
			"sandbox": "read-only",
			"wait":    false,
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

// TestW3B3b_WriteLeaseConflictAndParentIntentBlocksSubagent verifies Acceptance 1:
//  1. Two writable subagents targeting the same path: one acquires the lease in
//     write_leases while the second receives ErrWriteLeaseConflict.
//  2. While a root tool holds an unsettled intent in tools(status='intent', canonical_path),
//     a subagent cannot acquire a lease on an overlapping path until the intent settles.
func TestW3B3b_WriteLeaseConflictAndParentIntentBlocksSubagent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	dirA := filepath.Join(canonWork, "dirA")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "leases.sqlite")
	rootJournal, err := filejournal.Open(canonWork, filepath.Join(t.TempDir(), "root-journal"))
	if err != nil {
		t.Fatal(err)
	}

	releaseFirst := make(chan struct{})
	firstStarted := make(chan struct{}, 1)
	prov := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		select {
		case firstStarted <- struct{}{}:
		default:
		}
		<-releaseFirst
		return stopTextReply("done"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
		Journal:           rootJournal,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Part A: Two writable subagents targeting the same directory dirA.
	spawnTool := mgr.spawnTool(callerScope{})
	args1, _ := json.Marshal(map[string]any{
		"id": "writer-1", "sandbox": "workspace-write", "work_dir": "dirA", "prompt": "edit dirA", "wait": false,
	})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID: 101, Arguments: args1,
	}); err != nil {
		t.Fatalf("first writable subagent spawn failed: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for writer-1 to start")
	}

	args2, _ := json.Marshal(map[string]any{
		"id": "writer-2", "sandbox": "workspace-write", "work_dir": "dirA", "prompt": "edit dirA too", "wait": false,
	})
	_, conflictErr := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID: 102, Arguments: args2,
	})
	if !errors.Is(conflictErr, ErrWriteLeaseConflict) {
		t.Fatalf("second overlapping subagent spawn = %v, want ErrWriteLeaseConflict", conflictErr)
	}

	close(releaseFirst)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if queryWriteLeaseCount(t, dbPath) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if n := queryWriteLeaseCount(t, dbPath); n != 0 {
		t.Fatalf("write_leases not released after writer-1 settled: count=%d", n)
	}

	// Part B: Root tool holds an unsettled tools(status='intent', canonical_path) on dirA/file.txt.
	// Use a real root Prompt executing a blocking ReplayContained write tool so durablesession
	// records tools(status='intent', canonical_path) in SQLite.
	intentEntered := make(chan struct{}, 1)
	releaseIntent := make(chan struct{})
	rawWrite, err := codingtools.New(canonWork, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	blockingWrite := blockingContainedTool{
		inner:   filejournal.Wrap(rawWrite, rootJournal)[0],
		entered: intentEntered,
		release: releaseIntent,
	}
	var rootTurn int
	rootProv := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		rootTurn++
		if rootTurn == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "tc-root-write",
					Name:      "edit",
					Arguments: json.RawMessage(`{"path":"dirA/file.txt","content":"from-root"}`),
				}},
			}, nil
		}
		return stopTextReply("root done"), nil
	})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: rootProv,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append([]agent.Tool{blockingWrite}, mgr.Tools()...),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	promptDone := make(chan error, 1)
	go func() {
		promptDone <- s2.Prompt(ctx, "write file in dirA")
	}()
	select {
	case <-intentEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for root write tool to enter Execute with active intent")
	}

	args3, _ := json.Marshal(map[string]any{
		"id": "writer-3", "sandbox": "workspace-write", "work_dir": "dirA", "prompt": "overlap parent intent", "wait": false,
	})
	_, intentConflictErr := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID: 103, Arguments: args3,
	})
	if !errors.Is(intentConflictErr, ErrWriteLeaseConflict) {
		close(releaseIntent)
		t.Fatalf("subagent overlapping active parent intent = %v, want ErrWriteLeaseConflict", intentConflictErr)
	}

	// Release root write so the intent settles -> overlapping subagent lease now succeeds.
	close(releaseIntent)
	if err := <-promptDone; err != nil {
		t.Fatalf("root Prompt failed: %v", err)
	}
	lk, err := mgr.AcquireWriteLease(ctx, "writer-after-intent", dirA)
	if err != nil {
		t.Fatalf("AcquireWriteLease after parent intent settled: %v", err)
	}
	if err := mgr.ReleaseWriteLease(ctx, lk); err != nil {
		t.Fatalf("ReleaseWriteLease: %v", err)
	}
}

type blockingContainedTool struct {
	inner   agent.Tool
	entered chan struct{}
	release chan struct{}
}

func (b blockingContainedTool) Spec() agent.ToolSpec { return b.inner.Spec() }
func (b blockingContainedTool) ReplayPolicy() durable.ReplayPolicy {
	return durable.ReplayContained
}
func (b blockingContainedTool) ToolRecovery() *durable.ToolRecovery {
	return b.inner.(containedTool).ToolRecovery()
}
func (b blockingContainedTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	return b.inner.(interface {
		ResolveContainedPath(json.RawMessage) (string, error)
	}).ResolveContainedPath(args)
}
func (b blockingContainedTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.inner.Execute(ctx, args, update)
}

// TestW3B3b_SharedRootJournalFreezeBlocksParentAndSubagent verifies Acceptance 2:
// Parent and subagents share one root *filejournal.Journal (no per-subagent journal dirs),
// and tampering with a pre-image triggers freeze that blocks both parent and subagent writes.
func TestW3B3b_SharedRootJournalFreezeBlocksParentAndSubagent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}
	targetFile := filepath.Join(canonWork, "shared.txt")
	if err := os.WriteFile(targetFile, []byte("original\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(t.TempDir(), "shared-journal.sqlite")
	journalDir := filepath.Join(t.TempDir(), "root-journal")
	rootJournal, err := filejournal.Open(canonWork, journalDir)
	if err != nil {
		t.Fatal(err)
	}

	prov := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return stopTextReply("ok"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "mock",
		WorkDir:           canonWork,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
		Journal:           rootJournal,
	})
	rawParent, err := codingtools.New(canonWork, []string{"read", "edit"})
	if err != nil {
		t.Fatal(err)
	}
	parentTools := WrapParentTools(filejournal.Wrap(rawParent, rootJournal), mgr, canonWork)

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      canonWork,
		Tools:    append(parentTools, mgr.Tools()...),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Build child tools for a writable subagent and verify no per-subagent journal dir is created.
	childTools, err := buildTestChildTools(t, mgr, ctx, s, SubagentRecord{
		ID:      "child-w",
		Sandbox: "workspace-write",
		WorkDir: canonWork,
		Depth:   1,
	}, mgr.config())
	if err != nil {
		t.Fatalf("buildChildTools: %v", err)
	}
	subagentsDir := strings.TrimSuffix(dbPath, filepath.Ext(dbPath)) + ".subagents"
	if _, statErr := os.Stat(subagentsDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no per-subagent journal directory %q, stat err=%v", subagentsDir, statErr)
	}

	var parentWrite, childWrite agent.Tool
	for _, tl := range parentTools {
		if tl.Spec().Name == "edit" {
			parentWrite = tl
		}
	}
	for _, tl := range childTools {
		if tl.Spec().Name == "edit" {
			childWrite = tl
		}
	}
	if parentWrite == nil || childWrite == nil {
		t.Fatalf("expected write tool on both parent (%v) and child (%v)", parentWrite != nil, childWrite != nil)
	}

	// Capture a snapshot via the shared journal, tamper with its pre-image, and trigger Restore -> freeze!
	snapID, err := rootJournal.PrepareFile(ctx, "shared.txt")
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	preimagePath := filepath.Join(journalDir, "file-journal", snapID, "preimage")
	if err := os.WriteFile(preimagePath, []byte("TAMPERED"), 0o600); err != nil {
		t.Fatalf("tamper preimage: %v", err)
	}
	if err := rootJournal.RestoreFile(ctx, snapID); !errors.Is(err, filejournal.ErrJournalFrozen) {
		t.Fatalf("RestoreFile after tamper = %v, want ErrJournalFrozen", err)
	}
	if !rootJournal.IsFrozen() {
		t.Fatal("expected shared root journal to be frozen after preimage tamper")
	}

	// Both parent and subagent writes MUST be blocked by ErrJournalFrozen.
	writeArgs := json.RawMessage(`{"path":"shared.txt","content":"new"}`)
	if _, err := parentWrite.Execute(ctx, writeArgs, nil); !errors.Is(err, filejournal.ErrJournalFrozen) {
		t.Fatalf("parent write on frozen journal = %v, want ErrJournalFrozen", err)
	}
	if _, err := childWrite.Execute(ctx, writeArgs, nil); !errors.Is(err, filejournal.ErrJournalFrozen) {
		t.Fatalf("subagent write on frozen journal = %v, want ErrJournalFrozen", err)
	}
	if _, err := childWrite.(containedTool).ToolRecovery().Prepare(ctx, "w/0", writeArgs); !errors.Is(err, filejournal.ErrJournalFrozen) {
		t.Fatalf("subagent Prepare on frozen journal = %v, want ErrJournalFrozen", err)
	}
}

// TestReattachSessionPreservesActiveEphemeralWriteLease verifies that calling
// AttachSession again on an already-open session does not wipe an active root
// ephemeral write lease (e.g. held by an in-flight root bash tool).
func TestReattachSessionPreservesActiveEphemeralWriteLease(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "reattach.sqlite")

	prov := providerFunc(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return stopTextReply("ok"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "mock",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      workDir,
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("s.Close: %v", err)
		}
	})

	leaseKey, err := mgr.AcquireWriteLease(ctx, durable.RootConversationID, workDir)
	if err != nil {
		t.Fatalf("AcquireWriteLease(root): %v", err)
	}
	if leaseKey == "" {
		t.Fatal("expected non-empty ephemeral root lease key")
	}

	// Re-attaching the same session must only refresh hooks and preserve the active ephemeral lease.
	if err := mgr.AttachSession(s); err != nil {
		t.Fatalf("second AttachSession: %v", err)
	}

	var leases []durable.WriteLease
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		leases, err = tx.ListWriteLeases()
		return err
	}); err != nil {
		t.Fatalf("ListWriteLeases: %v", err)
	}
	if len(leases) != 1 || leases[0].LeaseKey != leaseKey || leases[0].Scope != "ephemeral" {
		t.Fatalf("expected active ephemeral lease %q to survive re-AttachSession, got %+v", leaseKey, leases)
	}
}

type prepareWindowRaceTool struct {
	path        string
	onPrepare   func(ctx context.Context) error
	cleanedRefs []string
}

func (t *prepareWindowRaceTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: "edit", Description: "race test write"}
}

func (t *prepareWindowRaceTool) ReplayPolicy() durable.ReplayPolicy {
	return durable.ReplayContained
}

func (t *prepareWindowRaceTool) ResolveContainedPath(_ json.RawMessage) (string, error) {
	return t.path, nil
}

func (t *prepareWindowRaceTool) ToolRecovery() *durable.ToolRecovery {
	return &durable.ToolRecovery{
		Prepare: func(ctx context.Context, _ string, _ json.RawMessage) (string, error) {
			if t.onPrepare != nil {
				if err := t.onPrepare(ctx); err != nil {
					return "", err
				}
			}
			return "snap-race-1", nil
		},
		Recover: func(_ context.Context, _ durable.ToolIntent) error { return nil },
		Cleanup: func(_ context.Context, ref string) {
			t.cleanedRefs = append(t.cleanedRefs, ref)
		},
	}
}

func (t *prepareWindowRaceTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: "written"}}, nil
}

// TestParentToolIntentCommitRechecksWriteLeaseOverlap verifies that if a subagent
// acquires a conflicting write lease in the window between a root ReplayContained
// tool's Prepare returning and RecordToolIntent committing, the commit transaction
// rejects the intent, cleans up the pre-image, and leaves no unsettled tool intent.
func TestParentToolIntentCommitRechecksWriteLeaseOverlap(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "intent-race.sqlite")
	targetPath := filepath.Join(workDir, "target.txt")

	var mgr *TreeManager
	raceTool := &prepareWindowRaceTool{
		path: targetPath,
		onPrepare: func(callCtx context.Context) error {
			// Inject a conflicting subagent write lease right before Prepare returns,
			// simulating a subagent acquiring a lease in the Prepare -> Commit window.
			_, err := mgr.AcquireWriteLease(callCtx, "sub-racer", workDir)
			return err
		},
	}

	var calls int
	prov := providerFunc(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		calls++
		if calls == 1 {
			return toolCallReply(makeToolBlock("w1", "edit", `{"path":"target.txt","content":"hello"}`)), nil
		}
		return stopTextReply("done"), nil
	})
	mgr = NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "mock",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "mock",
		CWD:      workDir,
		Tools:    []agent.Tool{raceTool},
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("s.Close: %v", err)
		}
	})

	if err := s.Prompt(ctx, "write target"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	// Verify tool call received a write lease conflict error.
	var sawConflict bool
	for _, msg := range s.Messages() {
		if msg.Role == "tool" && msg.ToolCallID == "w1" && msg.IsError {
			for _, b := range msg.Content {
				if strings.Contains(b.Text, "write lease conflict") {
					sawConflict = true
				}
			}
		}
	}
	if !sawConflict {
		t.Fatalf("expected root tool call w1 to fail with write lease conflict, msgs=%+v", s.Messages())
	}
	if len(raceTool.cleanedRefs) != 1 || raceTool.cleanedRefs[0] != "snap-race-1" {
		t.Fatalf("expected pre-image snap-race-1 to be cleaned up on commit conflict, got %v", raceTool.cleanedRefs)
	}
	var activeIntents []durable.ActiveIntentPath
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		activeIntents, err = tx.ActiveToolIntentPaths()
		return err
	}); err != nil {
		t.Fatalf("ActiveToolIntentPaths: %v", err)
	}
	if len(activeIntents) != 0 {
		t.Fatalf("expected 0 unsettled tool intents after commit conflict, got %+v", activeIntents)
	}
}
