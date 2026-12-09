package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type rfMockProvider struct {
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p rfMockProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	reply, err := p.fn(ctx, req)
	if err != nil {
		return agent.Reply{}, err
	}
	for _, b := range reply.Content {
		if err := emit(b); err != nil {
			return agent.Reply{}, err
		}
	}
	return reply, nil
}

// TestP0_1_SubagentSymlinkProtectedFilesAndJournalRecoveryBlocked verifies P0-1:
// Symlinks inside a subagent workDir pointing to external/protected .sqlite/.db/journal files
// are rejected for read, write, edit, and journal Prepare/Recover without truncating originals.
func TestP0_1_SubagentSymlinkProtectedFilesAndJournalRecoveryBlocked(t *testing.T) {
	ctx := context.Background()
	outerDir := t.TempDir()
	workDir := filepath.Join(outerDir, "work")
	if err := os.MkdirAll(filepath.Join(workDir, "s.subagents"), 0o755); err != nil {
		t.Fatal(err)
	}

	outerSQLite := filepath.Join(outerDir, "root.sqlite")
	innerSQLite := filepath.Join(workDir, "sub.sqlite")
	innerDB := filepath.Join(workDir, "app.db")
	innerJournal := filepath.Join(workDir, "s.subagents", "a.journal")
	normalFile := filepath.Join(workDir, "safe.txt")

	const origSQLite = "SQLITE_HEADER_INTACT"
	const origDB = "DB_HEADER_INTACT"
	const origJournal = "JOURNAL_INTACT"
	if err := os.WriteFile(outerSQLite, []byte(origSQLite), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(innerSQLite, []byte(origSQLite), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(innerDB, []byte(origDB), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(innerJournal, []byte(origJournal), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(normalFile, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create innocent-looking symlink aliases pointing to protected/external targets.
	if err := os.Symlink("../root.sqlite", filepath.Join(workDir, "alias_outer.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sub.sqlite", filepath.Join(workDir, "alias_inner.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("app.db", filepath.Join(workDir, "alias_db.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("s.subagents/a.journal", filepath.Join(workDir, "alias_journal.txt")); err != nil {
		t.Fatal(err)
	}

	backend, err := newConfinedSubagentBackend(workDir, false)
	if err != nil {
		t.Fatal(err)
	}
	rawTools, err := codingtools.NewWithBackend(backend, []string{"read", "write", "edit"})
	if err != nil {
		t.Fatal(err)
	}
	journalDir := filepath.Join(outerDir, "child.journal")
	j, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	tools := wrapSubagentJournalTools(rawTools, backend, j)
	byName := make(map[string]agent.Tool, len(tools))
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}

	for _, alias := range []string{"alias_outer.txt", "alias_inner.txt", "alias_db.txt", "alias_journal.txt"} {
		if _, err := byName["read"].Execute(ctx, json.RawMessage(`{"path":"`+alias+`"}`), nil); err == nil {
			t.Fatalf("read via symlink %q must be rejected", alias)
		}
		if _, err := byName["write"].Execute(ctx, json.RawMessage(`{"path":"`+alias+`","content":"PWNED"}`), nil); err == nil {
			t.Fatalf("write via symlink %q must be rejected", alias)
		}
		if _, err := byName["edit"].Execute(ctx, json.RawMessage(`{"path":"`+alias+`","oldText":"INTACT","newText":"PWNED"}`), nil); err == nil {
			t.Fatalf("edit via symlink %q must be rejected", alias)
		}
		rec := byName["write"].(containedTool).ToolRecovery()
		if _, err := rec.Prepare(ctx, "k", json.RawMessage(`{"path":"`+alias+`","content":"PWNED"}`)); err == nil {
			t.Fatalf("journal Prepare via symlink %q must be rejected", alias)
		}
	}

	// Verify none of the protected files were truncated or overwritten.
	if got, _ := os.ReadFile(outerSQLite); string(got) != origSQLite {
		t.Fatalf("outer root.sqlite was modified/truncated: %q", string(got))
	}
	if got, _ := os.ReadFile(innerSQLite); string(got) != origSQLite {
		t.Fatalf("inner sub.sqlite was modified/truncated: %q", string(got))
	}
	if got, _ := os.ReadFile(innerDB); string(got) != origDB {
		t.Fatalf("inner app.db was modified/truncated: %q", string(got))
	}
	if got, _ := os.ReadFile(innerJournal); string(got) != origJournal {
		t.Fatalf("inner journal was modified/truncated: %q", string(got))
	}

	// Test journal Recover tamper defense: prepare on safe.txt, then tamper meta.json
	// to point to sub.sqlite and ../root.sqlite -> Recover MUST reject and leave files untouched.
	writeRec := byName["write"].(containedTool).ToolRecovery()
	snapRef, err := writeRec.Prepare(ctx, "k-safe", json.RawMessage(`{"path":"safe.txt","content":"updated"}`))
	if err != nil {
		t.Fatalf("Prepare safe.txt: %v", err)
	}
	metaPath := filepath.Join(journalDir, "file-journal", snapRef, "meta.json")
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}

	for _, badTarget := range []string{innerSQLite, outerSQLite, filepath.Join(workDir, "alias_inner.txt")} {
		meta["target"] = badTarget
		tampered, _ := json.Marshal(meta)
		if err := os.WriteFile(metaPath, tampered, 0o600); err != nil {
			t.Fatal(err)
		}
		err := writeRec.Recover(ctx, durable.ToolIntent{
			ID:          "i1",
			Name:        "write",
			Arguments:   json.RawMessage(`{"path":"safe.txt","content":"updated"}`),
			SnapshotRef: snapRef,
		})
		if err == nil {
			t.Fatalf("Recover must reject tampered metadata target %q", badTarget)
		}
	}
	if got, _ := os.ReadFile(innerSQLite); string(got) != origSQLite {
		t.Fatalf("sub.sqlite was overwritten during tampered recovery: %q", string(got))
	}
	if got, _ := os.ReadFile(outerSQLite); string(got) != origSQLite {
		t.Fatalf("root.sqlite was overwritten during tampered recovery: %q", string(got))
	}
}

// TestP0_2_DowngradeToReadOnlyBlocksSendSubagentToHostChild verifies P0-2:
// Spawning a host subagent in host mode works; after downgrading to readonly mode,
// send_subagent targeting that host subagent is deterministically rejected.
func TestP0_2_DowngradeToReadOnlyBlocksSendSubagentToHostChild(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")

	var sendErrText string
	var rootTurn atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "worker-w" {
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "child-ok"}}}, nil
		}
		for _, m := range req.Messages {
			if m.Role == "tool" && m.ToolCallID == "call-send" && m.IsError {
				sendErrText = m.Content[0].Text
			}
		}
		switch rootTurn.Add(1) {
		case 1:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-spawn",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"worker-w","mode":"host","prompt":"turn1","wait":true}`),
				}},
			}, nil
		case 2:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "spawned"}}}, nil
		case 3:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-send",
					Name:      "send_subagent",
					Arguments: json.RawMessage(`{"id":"worker-w","prompt":"turn2-forbidden","wait":true}`),
				}},
			}, nil
		default:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "host",
		MaxDepth:   1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Turn 1 in host mode succeeds.
	if err := s.Prompt(ctx, "spawn host worker"); err != nil {
		t.Fatalf("Prompt 1: %v", err)
	}

	// Downgrade parent mode to readonly!
	mgr.UpdateConfig(nil, "", "readonly", "", nil)

	// Turn 2 attempts send_subagent to existing host worker -> MUST be deterministically rejected!
	if err := s.Prompt(ctx, "send follow-up after downgrade"); err != nil {
		t.Fatalf("Prompt 2: %v", err)
	}
	if !strings.Contains(sendErrText, "readonly") {
		t.Fatalf("expected readonly rejection on send_subagent, got %q", sendErrText)
	}

	// Also verify buildChildTools refuses host tools when downgraded to readonly.
	if _, err := mgr.buildChildTools(t.Context(), s.SubagentHost(), SubagentRecord{
		ID: "worker-w", Mode: "host", WorkDir: workDir, JournalDir: filepath.Join(t.TempDir(), "j"),
	}, mgr.config()); err == nil {
		t.Fatal("buildChildTools must refuse host tools when parent is downgraded to readonly")
	}
}

// TestP0_3_NestedCancelEnforcesStrictDescendantNoDeadlock verifies P0-3:
// Under maxDepth=2, a child attempting cancel_subagent on itself or on a sibling
// immediately gets an error without deadlocking, while canceling its own grandchild succeeds.
func TestP0_3_NestedCancelEnforcesStrictDescendantNoDeadlock(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "nested-cancel.sqlite")

	var (
		mu            sync.Mutex
		selfCancelErr string
		sibCancelErr  string
		grandCanceled bool
		sibStarted    = make(chan struct{})
		releaseSib    = make(chan struct{})
		grandStarted  = make(chan struct{})
	)

	var rootStep, childAStep atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		switch id.AgentID {
		case "sib-b":
			select {
			case <-sibStarted:
			default:
				close(sibStarted)
			}
			select {
			case <-releaseSib:
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "sib-done"}}}, nil
		case "grand-g":
			select {
			case <-grandStarted:
			default:
				close(grandStarted)
			}
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		case "child-a":
			for _, m := range req.Messages {
				if m.Role == "tool" {
					mu.Lock()
					switch m.ToolCallID {
					case "cancel-self":
						selfCancelErr = m.Content[0].Text
					case "cancel-sib":
						sibCancelErr = m.Content[0].Text
					case "cancel-grand":
						if !m.IsError && strings.Contains(m.Content[0].Text, "grand-g") {
							grandCanceled = true
						}
					}
					mu.Unlock()
				}
			}
			switch childAStep.Add(1) {
			case 1:
				<-sibStarted
				// Spawn grandchild first, then attempt self-cancel & sibling-cancel!
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        "spawn-grand",
						Name:      "spawn_subagent",
						Arguments: json.RawMessage(`{"id":"grand-g","prompt":"loop","wait":false}`),
					}},
				}, nil
			case 2:
				<-grandStarted
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "cancel-self", Name: "cancel_subagent", Arguments: json.RawMessage(`{"id":"child-a"}`)},
						{Type: "tool_call", ID: "cancel-sib", Name: "cancel_subagent", Arguments: json.RawMessage(`{"id":"sib-b"}`)},
						{Type: "tool_call", ID: "cancel-grand", Name: "cancel_subagent", Arguments: json.RawMessage(`{"id":"grand-g"}`)},
					},
				}, nil
			default:
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "child-a-finished"}}}, nil
			}
		default:
			switch rootStep.Add(1) {
			case 1:
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "sp-b", Name: "spawn_subagent", Arguments: json.RawMessage(`{"id":"sib-b","prompt":"stay","wait":false}`)},
						{Type: "tool_call", ID: "sp-a", Name: "spawn_subagent", Arguments: json.RawMessage(`{"id":"child-a","prompt":"test cancels","wait":true}`)},
					},
				}, nil
			default:
				select {
				case <-releaseSib:
				default:
					close(releaseSib)
				}
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "root-finished"}}}, nil
			}
		}
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "readonly",
		MaxDepth:   2,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Prompt(runCtx, "run nested cancel test"); err != nil {
		t.Fatalf("Prompt failed or deadlocked: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(selfCancelErr, "cannot cancel itself") {
		t.Fatalf("expected self-cancel error, got %q", selfCancelErr)
	}
	if !strings.Contains(sibCancelErr, "not authorized") {
		t.Fatalf("expected sibling-cancel authorization error, got %q", sibCancelErr)
	}
	if !grandCanceled {
		t.Fatal("expected child-a to successfully cancel its strict descendant grand-g")
	}
}

// TestP1_Tree_1_PoolReleaseClosureMatchesAcquiredPool verifies P1-Tree-1.
func TestP1_Tree_1_PoolReleaseClosureMatchesAcquiredPool(t *testing.T) {
	poolA := NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeExecute})
	poolB := NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeExecute})
	mgr := NewTreeManager(TreeConfig{Pool: poolA})

	release, err := mgr.acquirePoolSlot(context.Background())
	if err != nil {
		t.Fatalf("acquirePoolSlot: %v", err)
	}
	// Swap pool mid-flight!
	mgr.SetPool(poolB)
	if mgr.Pool() != poolB {
		t.Fatal("Pool() should reflect updated poolB")
	}
	// Release must return the slot to poolA (not block/panic reading empty poolB.sem!).
	release()
	release() // idempotent

	select {
	case poolA.sem <- struct{}{}:
		<-poolA.sem
	default:
		t.Fatal("poolA slot was leaked after SetPool swap")
	}
}

// TestP1_Tree_2_SessionSwitchIsolatesHostBindings verifies P1-Tree-2:
// Session A's running background subagent driver commits ONLY to Session A even after
// TreeManager attaches to Session B.
func TestP1_Tree_2_SessionSwitchIsolatesHostBindings(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbA := filepath.Join(t.TempDir(), "session-a.sqlite")
	dbB := filepath.Join(t.TempDir(), "session-b.sqlite")

	driverPaused := make(chan struct{})
	releaseDriver := make(chan struct{})

	var rootStep atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "sub-a" {
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done-in-A"}}}, nil
		}
		if rootStep.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp-a",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"sub-a","prompt":"work in A","wait":false}`),
				}},
			}, nil
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "root-a-ok"}}}, nil
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "readonly",
		MaxDepth:   1,
		TestHook: func(event, agentID string, _ int) {
			if event == "driver_after_child_turn" && agentID == "sub-a" {
				close(driverPaused)
				<-releaseDriver
			}
		},
	})

	sA, err := durablesession.OpenWithOptions(ctx, dbA, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()

	if err := sA.Prompt(ctx, "spawn in A"); err != nil {
		t.Fatalf("Prompt A: %v", err)
	}
	<-driverPaused

	// Now open & attach Session B while Session A's driver is paused right before commit!
	sB, err := durablesession.OpenWithOptions(ctx, dbB, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()

	// Let Session A's driver finish and commit.
	close(releaseDriver)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		agentsA, err := InspectTree(ctx, dbA, "")
		if err == nil && len(agentsA) == 1 && !agentsA[0].Running && agentsA[0].LastStatus == "completed" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	agentsA, err := InspectTree(ctx, dbA, "")
	if err != nil || len(agentsA) != 1 || agentsA[0].LastStatus != "completed" {
		t.Fatalf("expected sub-a completed in Session A, got %+v err=%v", agentsA, err)
	}
	agentsB, err := InspectTree(ctx, dbB, "")
	if err != nil || len(agentsB) != 0 {
		t.Fatalf("Session B must remain clean without Session A subagents, got %+v err=%v", agentsB, err)
	}
}

// TestP1_Tree_3_ParentJournalPrepareHoldsLeaseUntilCleanup verifies P1-Tree-3:
// Once parent FileJournal Prepare takes a snapshot (before Execute/Commit), a host subagent
// trying to acquire an overlapping directory write lease is rejected until Cleanup releases it.
func TestP1_Tree_3_ParentJournalPrepareHoldsLeaseUntilCleanup(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "parent-lease.sqlite")
	journalDir := filepath.Join(t.TempDir(), "parent.journal")

	if err := os.WriteFile(filepath.Join(workDir, "target.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	prov := rfMockProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "ok"}}}, nil
	}}
	mgr := NewTreeManager(TreeConfig{
		Provider: prov, Model: "m", WorkDir: workDir, ParentMode: "host", MaxDepth: 1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rawWrite, err := codingtools.New(workDir, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	j, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := WrapParentTools(filejournal.Wrap(rawWrite, j), mgr, workDir)
	rec := wrapped[0].(containedTool).ToolRecovery()

	// Step 1: Parent calls Prepare (snapshot taken, NOT yet committed).
	snapRef, err := rec.Prepare(ctx, "write/0", json.RawMessage(`{"path":"target.txt","content":"v2"}`))
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	// Step 2: While parent intent is prepared & uncommitted, child host spawn on workDir MUST fail!
	spawnTool := mgr.spawnTool(callerScope{})
	_, spawnErr := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    100,
		Arguments: json.RawMessage(`{"id":"child-conflict","mode":"host","prompt":"write"}`),
	})
	if !errors.Is(spawnErr, ErrWriteLeaseConflict) {
		t.Fatalf("expected ErrWriteLeaseConflict while parent Prepare snapshot uncommitted, got %v", spawnErr)
	}

	// Step 3: After Cleanup settles the intent, child host lease succeeds!
	rec.Cleanup(ctx, snapRef)
	lk, err := mgr.AcquireWriteLease(ctx, "child-ok", workDir)
	if err != nil {
		t.Fatalf("expected child lease to succeed after parent Cleanup, got %v", err)
	}
	_ = mgr.ReleaseWriteLease(ctx, lk)
}

// TestP1_Tree_4_ReservedRootNamespaceRejected verifies P1-Tree-4.
func TestP1_Tree_4_ReservedRootNamespaceRejected(t *testing.T) {
	for _, bad := range []string{"root", "ROOT", "Root", "$root", "$internal"} {
		if err := validateSubagentID(bad); err == nil {
			t.Fatalf("expected reserved subagent ID %q to be rejected", bad)
		}
	}
	if got := subagentOpKey("", 42); got != "$root:42" {
		t.Fatalf("subagentOpKey for root = %q, want $root:42", got)
	}
}

// TestP1_Tree_5_DriverUnrecoverableFailureCleansRunningAndLease verifies P1-Tree-5:
// When a host driver fails unrecoverably (e.g. child DB open failure or child parks on
// non-nested external signal without nested waiters), root DB atomically clears Running=false,
// sets LastStatus="failed", releases WriteLease, and fails the driver task.
func TestP1_Tree_5_DriverUnrecoverableFailureCleansRunningAndLease(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "fail-clean.sqlite")

	// External durable tool that parks on an external signal (NOT a nested subagent waiter).
	externalParkTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "ext_park",
			Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		},
		Replay:  durable.ReplaySafe,
		Version: "1/ext_park",
		Run: func(_ context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`{}`),
					Signals:    []string{"external-only"},
				},
			}, nil
		},
	}

	var rootStep atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "bad-park" {
			return agent.Reply{
				StopReason: "tool_use",
				Content:    []agent.Block{{Type: "tool_call", ID: "c-ext", Name: "ext_park", Arguments: json.RawMessage(`{}`)}},
			}, nil
		}
		if rootStep.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp-bad",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"bad-park","mode":"host","prompt":"park externally","wait":true}`),
				}},
			}, nil
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "root-handled"}}}, nil
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:        prov,
		Model:           "m",
		WorkDir:         workDir,
		ParentMode:      "host",
		MaxDepth:        1,
		ExtraChildTools: []agent.Tool{externalParkTool},
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Prompt(ctx, "spawn child that parks externally"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	// Verify bad-park is Running=false, LastStatus="failed", and its write lease was released!
	agents, err := mgr.Inspect(ctx, "bad-park")
	if err != nil || len(agents) != 1 {
		t.Fatalf("Inspect: %+v err=%v", agents, err)
	}
	if agents[0].Running || agents[0].LastStatus != "failed" || agents[0].LastError == "" {
		t.Fatalf("expected failed clean state, got %+v", agents[0])
	}
	lk, err := mgr.AcquireWriteLease(ctx, "next-writer", workDir)
	if err != nil {
		t.Fatalf("write lease was leaked by failed driver: %v", err)
	}
	_ = mgr.ReleaseWriteLease(ctx, lk)
}

// TestP1_Hook_3_HostSubagentInheritsParentPreToolUsePolicy verifies P1-Hook-3:
// A host subagent inherits the parent's PreToolUse policy hook while keeping its own SessionID,
// so delegating to a host subagent cannot bypass parent PreToolUse deny rules.
func TestP1_Hook_3_HostSubagentInheritsParentPreToolUsePolicy(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "inherit-hook.sqlite")

	var (
		mu             sync.Mutex
		hookEvents     []durablesession.PreToolUseEvent
		childWriteDeny bool
	)
	policyHooks := durablesession.HookFuncs{
		OnPreToolUse: func(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
			mu.Lock()
			hookEvents = append(hookEvents, ev)
			mu.Unlock()
			if ev.ToolName == "write" && strings.Contains(string(ev.Arguments), "forbidden.txt") {
				return durablesession.PreToolUseResult{
					Decision: durablesession.PreToolDeny,
					Reason:   "parent policy forbids writing forbidden.txt",
				}, nil
			}
			return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
		},
	}

	var rootStep, childStep atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "host-child" {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.IsError && strings.Contains(m.Content[0].Text, "parent policy forbids") {
					mu.Lock()
					childWriteDeny = true
					mu.Unlock()
				}
			}
			if childStep.Add(1) == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        "c-w",
						Name:      "write",
						Arguments: json.RawMessage(`{"path":"forbidden.txt","content":"bypass"}`),
					}},
				}, nil
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "child-blocked"}}}, nil
		}
		if rootStep.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp-h",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"host-child","mode":"host","prompt":"try write","wait":true}`),
				}},
			}, nil
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "root-done"}}}, nil
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "host",
		MaxDepth:   1,
	})
	sessOpts := mgr.SessionOptions()
	sessOpts.Hooks = policyHooks // Installed on root session; host child must inherit it!

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, sessOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Prompt(ctx, "delegate host write"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workDir, "forbidden.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("forbidden.txt should NOT have been created, stat err=%v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !childWriteDeny {
		t.Fatal("expected host child write tool to be denied by inherited parent PreToolUse hook")
	}
	rootSID := s.SessionID()
	sawChildWrite := false
	for _, ev := range hookEvents {
		if ev.ToolName == "write" {
			sawChildWrite = true
			if ev.SessionID == "" || ev.SessionID == rootSID {
				t.Fatalf("expected child PreToolUseEvent to carry child's own SessionID distinct from root %q, got %q", rootSID, ev.SessionID)
			}
		}
	}
	if !sawChildWrite {
		t.Fatal("parent PreToolUse hook never observed child write tool call")
	}
}

// TestP1_Hook_5_SlowSubagentStopNeverBlocksDriverOrClose verifies P1-Hook-5 on TreeManager.
func TestP1_Hook_5_SlowSubagentStopNeverBlocksDriverOrClose(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "slow-stop.sqlite")

	unblock := make(chan struct{})
	defer close(unblock)
	slowHooks := durablesession.HookFuncs{
		OnSubagentStop: func(_ context.Context, _ durablesession.SubagentStopEvent) error {
			select {
			case <-time.After(30 * time.Second):
			case <-unblock:
			}
			return nil
		},
	}

	var rootStep atomic.Int32
	prov := rfMockProvider{fn: func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
		if agent.IdentityFromContext(ctx).AgentID == "fast-child" {
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "child-done"}}}, nil
		}
		if rootStep.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp-fast",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"fast-child","prompt":"hi","wait":true}`),
				}},
			}, nil
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "root-done"}}}, nil
	}}

	mgr := NewTreeManager(TreeConfig{
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "readonly",
		MaxDepth:   1,
		Hooks:      slowHooks,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}

	promptStart := time.Now()
	if err := s.Prompt(ctx, "run fast child with 30s slow SubagentStop hook"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if elapsed := time.Since(promptStart); elapsed > 1*time.Second {
		t.Fatalf("Prompt/driver blocked on 30s SubagentStop hook: %v", elapsed)
	}

	closeStart := time.Now()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 1*time.Second {
		t.Fatalf("Close blocked on 30s SubagentStop hook: %v", elapsed)
	}
}
