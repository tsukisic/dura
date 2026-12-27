//go:build unix

package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
)

func appendCallLog(logPath, tag string) {
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		panic(err)
	}
	_, _ = f.WriteString(tag + "\n")
	_ = f.Sync()
	_ = f.Close()
}

func countCallLog(t *testing.T, logPath, tag string) int {
	t.Helper()
	data, err := os.ReadFile(logPath)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatalf("read call log: %v", err)
	}
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == tag {
			count++
		}
	}
	return count
}

func countToolResultsInDB(t *testing.T, dbPath, toolCallID string) int {
	t.Helper()
	entries, err := durablesession.ReadTranscript(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("ReadTranscript(%s): %v", dbPath, err)
	}
	count := 0
	for _, e := range entries {
		if e.Message != nil && e.Message.Role == "tool" && e.Message.ToolCallID == toolCallID {
			count++
		}
	}
	return count
}

func writeMarker(markerPath string) {
	tmp := markerPath + ".tmp"
	_ = os.WriteFile(tmp, []byte("ready\n"), 0o600)
	_ = os.Rename(tmp, markerPath)
}

func runSIGKILLCrashAndRecover(t *testing.T, scenario string) (dbPath, logPath string) {
	t.Helper()
	dir := t.TempDir()
	workDir := filepath.Join(dir, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath = filepath.Join(dir, "root.sqlite")
	markerPath := filepath.Join(dir, "marker")
	logPath = filepath.Join(dir, "calls.log")

	// Phase 1: Spawn real child process and send real SIGKILL at the exact crash window.
	crashCmd := exec.Command(os.Args[0], "-test.run=^TestSubagentSIGKILLHelper$")
	crashCmd.Env = append(os.Environ(),
		"DURA_SIGKILL_HELPER=1",
		"DURA_SIGKILL_SCENARIO="+scenario,
		"DURA_SIGKILL_PHASE=crash",
		"DURA_SIGKILL_DB="+dbPath,
		"DURA_SIGKILL_WORKDIR="+workDir,
		"DURA_SIGKILL_MARKER="+markerPath,
		"DURA_SIGKILL_LOG="+logPath,
	)
	var crashOut strings.Builder
	crashCmd.Stdout = &crashOut
	crashCmd.Stderr = &crashOut
	if err := crashCmd.Start(); err != nil {
		t.Fatalf("start crash helper (%s): %v", scenario, err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- crashCmd.Wait()
	}()

	deadline := time.Now().Add(15 * time.Second)
	markerReached := false
	for time.Now().Before(deadline) {
		if _, err := os.Stat(markerPath); err == nil {
			markerReached = true
			break
		}
		select {
		case err := <-waitCh:
			t.Fatalf("crash helper (%s) exited before reaching marker: err=%v\noutput:\n%s", scenario, err, crashOut.String())
		default:
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !markerReached {
		_ = syscall.Kill(crashCmd.Process.Pid, syscall.SIGKILL)
		<-waitCh
		t.Fatalf("crash helper (%s) timed out waiting for marker\noutput:\n%s", scenario, crashOut.String())
	}

	// Send real SIGKILL to the child process!
	if err := syscall.Kill(crashCmd.Process.Pid, syscall.SIGKILL); err != nil {
		<-waitCh
		t.Fatalf("SIGKILL helper (%s): %v\noutput:\n%s", scenario, err, crashOut.String())
	}
	killErr := <-waitCh
	var exitErr *exec.ExitError
	if !errors.As(killErr, &exitErr) {
		t.Fatalf("expected SIGKILL exit error for %s, got %v", scenario, killErr)
	}
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); !ok || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("expected process killed by SIGKILL for %s, got %v", scenario, killErr)
	}

	// Phase 2: Launch fresh process to Resume with auto-compaction disabled and no TUI.
	recoverCmd := exec.Command(os.Args[0], "-test.run=^TestSubagentSIGKILLHelper$")
	recoverCmd.Env = append(os.Environ(),
		"DURA_SIGKILL_HELPER=1",
		"DURA_SIGKILL_SCENARIO="+scenario,
		"DURA_SIGKILL_PHASE=recover",
		"DURA_SIGKILL_DB="+dbPath,
		"DURA_SIGKILL_WORKDIR="+workDir,
		"DURA_SIGKILL_MARKER="+markerPath,
		"DURA_SIGKILL_LOG="+logPath,
	)
	out, err := recoverCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("recover helper (%s) failed: %v\noutput:\n%s", scenario, err, string(out))
	}
	return dbPath, logPath
}

func TestSubagentSIGKILLWindow1RootAdmittedBeforeChildTurnKey(t *testing.T) {
	t.Parallel()
	dbPath, logPath := runSIGKILLCrashAndRecover(t, "window1")

	subDB := filepath.Join(filepath.Dir(dbPath), "root.subagents", "w1.sqlite")
	if _, err := os.Stat(subDB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("window1: expected no separate child DB, stat err=%v", err)
	}
	if got := countCallLog(t, logPath, "child:w1"); got != 1 {
		t.Fatalf("window1: expected child w1 model calls == 1, got %d", got)
	}
	if got := countToolResultsInDB(t, dbPath, "spawn-w1"); got != 1 {
		t.Fatalf("window1: expected parent tool result injected once, got %d", got)
	}
	agents, err := InspectTree(context.Background(), dbPath, "w1")
	if err != nil || len(agents) != 1 || agents[0].LastStatus != "completed" || agents[0].LastSummary != "W1-DONE" {
		t.Fatalf("window1: unexpected agent state: %+v err=%v", agents, err)
	}
}

func TestSubagentSIGKILLWindow2ChildADoneChildBInFlight(t *testing.T) {
	t.Parallel()
	dbPath, logPath := runSIGKILLCrashAndRecover(t, "window2")

	if got := countCallLog(t, logPath, "child:a"); got != 1 {
		t.Fatalf("window2: child A must NOT re-run after SIGKILL; expected 1 model call, got %d", got)
	}
	if got := countToolResultsInDB(t, dbPath, "wait-ab"); got != 1 {
		t.Fatalf("window2: expected parent wait_subagents tool result injected exactly once, got %d", got)
	}
	agents, err := InspectTree(context.Background(), dbPath, "")
	if err != nil {
		t.Fatalf("window2: InspectTree: %v", err)
	}
	byID := map[string]AgentInspection{}
	for _, a := range agents {
		byID[a.ID] = a
	}
	if byID["a"].LastStatus != "completed" || byID["a"].LastSummary != "A-DONE" {
		t.Fatalf("window2: unexpected child A state: %+v", byID["a"])
	}
	if byID["b"].LastStatus != "completed" || byID["b"].LastSummary != "B-DONE" {
		t.Fatalf("window2: unexpected child B state: %+v", byID["b"])
	}
}

func TestSubagentSIGKILLWindow3ChildDoneBeforeRootBackfill(t *testing.T) {
	t.Parallel()
	dbPath, logPath := runSIGKILLCrashAndRecover(t, "window3")

	if got := countCallLog(t, logPath, "child:w3"); got != 1 {
		t.Fatalf("window3: child W3 must NOT re-run after SIGKILL; expected 1 model call, got %d", got)
	}
	if got := countToolResultsInDB(t, dbPath, "spawn-w3"); got != 1 {
		t.Fatalf("window3: expected parent tool result injected once, got %d", got)
	}
	agents, err := InspectTree(context.Background(), dbPath, "w3")
	if err != nil || len(agents) != 1 || agents[0].LastStatus != "completed" || agents[0].LastSummary != "W3-DONE" {
		t.Fatalf("window3: unexpected agent state: %+v err=%v", agents, err)
	}
}

// TestSubagentSIGKILLHelper is executed only inside spawned child test processes.
func TestSubagentSIGKILLHelper(t *testing.T) {
	t.Parallel()
	if os.Getenv("DURA_SIGKILL_HELPER") != "1" {
		t.Skip("helper subprocess only")
	}
	ctx := context.Background()
	scenario := os.Getenv("DURA_SIGKILL_SCENARIO")
	phase := os.Getenv("DURA_SIGKILL_PHASE")
	dbPath := os.Getenv("DURA_SIGKILL_DB")
	workDir := os.Getenv("DURA_SIGKILL_WORKDIR")
	markerPath := os.Getenv("DURA_SIGKILL_MARKER")
	logPath := os.Getenv("DURA_SIGKILL_LOG")

	var rootTurn atomic.Int32
	var mgr *TreeManager
	hasWriteLease := func(callCtx context.Context, convID string) bool {
		if mgr == nil || mgr.session() == nil {
			return false
		}
		found := false
		if err := mgr.session().Transaction(callCtx, func(tx *durable.Tx) error {
			leases, err := tx.ListWriteLeases()
			if err != nil {
				return err
			}
			for _, l := range leases {
				if l.ConversationID == convID {
					found = true
					break
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ListWriteLeases(%s): %v", convID, err)
		}
		return found
	}

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		switch scenario {
		case "window1":
			if id.AgentID == "w1" {
				if phase == "crash" {
					writeMarker(markerPath)
					time.Sleep(time.Hour) // wait for real SIGKILL mid-child-generation
				}
				appendCallLog(logPath, "child:w1")
				return stopTextReply("W1-DONE"), nil
			}
			// Root
			hasToolResult := false
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "spawn-w1" {
					hasToolResult = true
				}
			}
			if !hasToolResult {
				return toolCallReply(makeToolBlock("spawn-w1", "spawn_subagent", `{"id":"w1","prompt":"hello w1","wait":true}`)), nil
			}
			return stopTextReply("root-w1-done"), nil

		case "window2":
			switch id.AgentID {
			case "a":
				appendCallLog(logPath, "child:a")
				return stopTextReply("A-DONE"), nil
			case "b":
				appendCallLog(logPath, "child:b")
				if phase == "crash" {
					// Wait until child A has durably settled in the root DB before triggering SIGKILL.
					for {
						info, err := InspectTree(ctx, dbPath, "a")
						if err == nil && len(info) == 1 && !info[0].Running && info[0].LastStatus == "completed" {
							break
						}
						time.Sleep(15 * time.Millisecond)
					}
					writeMarker(markerPath)
					time.Sleep(time.Hour) // block until real SIGKILL arrives
				}
				return stopTextReply("B-DONE"), nil
			default:
				// Root: spawn a & b (wait:false) -> wait_subagents([a,b]) -> finish
				hasSpawnA, hasSpawnB, hasWait := false, false, false
				for _, m := range req.Messages {
					if m.Role == "tool" {
						switch m.ToolCallID {
						case "spawn-a":
							hasSpawnA = true
						case "spawn-b":
							hasSpawnB = true
						case "wait-ab":
							hasWait = true
						}
					}
				}
				if !hasSpawnA || !hasSpawnB {
					return toolCallReply(
						makeToolBlock("spawn-a", "spawn_subagent", `{"id":"a","prompt":"work A","wait":false}`),
						makeToolBlock("spawn-b", "spawn_subagent", `{"id":"b","prompt":"work B","wait":false}`),
					), nil
				}
				if !hasWait {
					return toolCallReply(makeToolBlock("wait-ab", "wait_subagents", `{"ids":["a","b"],"policy":"all_settled"}`)), nil
				}
				return stopTextReply("root-w2-done"), nil
			}

		case "lease_held":
			if id.AgentID == "lw1" {
				if phase == "crash" {
					if !hasWriteLease(ctx, "lw1") {
						t.Fatalf("expected lw1 to hold write lease before SIGKILL")
					}
					appendCallLog(logPath, "lease_held_before_kill")
					writeMarker(markerPath)
					time.Sleep(time.Hour) // wait for real SIGKILL while holding write_leases row
				}
				if !hasWriteLease(ctx, "lw1") {
					t.Fatalf("expected lw1 to still hold write lease during recovery before returning")
				}
				appendCallLog(logPath, "lease_held_during_recover")
				appendCallLog(logPath, "child:lw1")
				return stopTextReply("LW1-DONE"), nil
			}
			hasToolResult := false
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "spawn-lw1" {
					hasToolResult = true
				}
			}
			if !hasToolResult {
				return toolCallReply(makeToolBlock("spawn-lw1", "spawn_subagent", `{"id":"lw1","sandbox":"workspace-write","prompt":"write while leased","wait":true}`)), nil
			}
			return stopTextReply("root-lw1-done"), nil

		case "window3":
			if id.AgentID == "w3" {
				appendCallLog(logPath, "child:w3")
				return stopTextReply("W3-DONE"), nil
			}
			hasToolResult := false
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "spawn-w3" {
					hasToolResult = true
				}
			}
			if !hasToolResult {
				_ = rootTurn.Add(1)
				return toolCallReply(makeToolBlock("spawn-w3", "spawn_subagent", `{"id":"w3","prompt":"work w3","wait":true}`)), nil
			}
			if phase == "crash" {
				writeMarker(markerPath)
				time.Sleep(time.Hour) // wait for real SIGKILL after child settled and parent woke
			}
			return stopTextReply("root-w3-done"), nil
		default:
			t.Fatalf("unknown scenario %q", scenario)
			return agent.Reply{}, nil
		}
	})

	allowedMode := codingtools.ModeReadOnly
	parentMode := "read-only"
	if scenario == "lease_held" {
		allowedMode = codingtools.ModeExecute
		parentMode = "danger-full-access"
	}
	mgr = NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: allowedMode}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: parentMode,
		MaxDepth:          1,
	})

	// AutoCompaction explicitly disabled (zero value), no TUI, single Prompt / Resume.
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider:       prov,
		Model:          "m",
		Tools:          mgr.Tools(),
		AutoCompaction: sdk.AutoCompactionConfig{},
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatalf("OpenWithOptions: %v", err)
	}
	defer s.Close()

	if phase == "crash" {
		if err := s.Prompt(ctx, "start "+scenario); err != nil {
			t.Fatalf("Prompt(%s): %v", scenario, err)
		}
		return
	}

	// Recover phase: single Resume call must drive everything to completion.
	recoverCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := s.Resume(recoverCtx); err != nil {
		t.Fatalf("Resume(%s): %v", scenario, err)
	}

	// Verify final root assistant reply was produced.
	msgs := s.Messages()
	lastText, _ := lastAssistantText(msgs, 0)
	var want string
	switch scenario {
	case "window1":
		want = "root-w1-done"
	case "window2":
		want = "root-w2-done"
	case "window3":
		want = "root-w3-done"
	case "lease_held":
		want = "root-lw1-done"
	}
	if lastText != want {
		raw, _ := json.Marshal(msgs)
		t.Fatalf("recover(%s): expected final reply %q, got %q (msgs=%s)", scenario, want, lastText, string(raw))
	}
}

// TestW3B3b_SIGKILLDuringWriteLeaseReleasesOnRecovery verifies Acceptance 3:
// When a process is SIGKILL'd while a writable subagent holds a write_leases row,
// restarting recovers the subagent to completion and releases the write lease with zero residue.
func TestW3B3b_SIGKILLDuringWriteLeaseReleasesOnRecovery(t *testing.T) {
	t.Parallel()
	dbPath, logPath := runSIGKILLCrashAndRecover(t, "lease_held")
	if got := countCallLog(t, logPath, "lease_held_before_kill"); got != 1 {
		t.Fatalf("expected lw1 to hold write lease before SIGKILL, got %d", got)
	}
	if got := countCallLog(t, logPath, "lease_held_during_recover"); got != 1 {
		t.Fatalf("expected lw1 to still hold write lease during recovery before returning, got %d", got)
	}
	if got := countCallLog(t, logPath, "child:lw1"); got != 1 {
		t.Fatalf("expected child lw1 to execute once on recovery, got %d", got)
	}
	if n := queryWriteLeaseCount(t, dbPath); n != 0 {
		t.Fatalf("expected 0 residual write_leases after SIGKILL recovery, got %d", n)
	}
}
