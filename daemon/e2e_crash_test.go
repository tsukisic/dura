package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// shortTempDir creates a short temp directory under /tmp so macOS Unix domain
// socket paths (<dataDir>/durad.sock, <dataDir>/acp.sock) stay well under 104 bytes.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "dura-e2e-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// scriptedProvider replays predetermined replies based on message history.
type scriptedProvider struct {
	mu      sync.Mutex
	calls   int
	handler func(call int, req agent.Request) (agent.Reply, error)
}

func (p *scriptedProvider) Stream(_ context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	p.mu.Lock()
	p.calls++
	n := p.calls
	h := p.handler
	p.mu.Unlock()
	reply, err := h(n, req)
	if err != nil {
		return agent.Reply{}, err
	}
	if emit != nil {
		for _, blk := range reply.Content {
			_ = emit(blk)
		}
	}
	return reply, nil
}

// containedCrashTool is a ReplayContained tool backed by a real filejournal.Journal.
// When DURA_E2E_CRASH_ON_EXEC=1, it mutates the target file with partial corrupt
// bytes, prints READY_FOR_SIGKILL, and blocks forever awaiting SIGKILL.
type containedCrashTool struct {
	journal *filejournal.Journal
	cwd     string
}

func (c *containedCrashTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "contained_write",
		Description: "Write content to a file with filejournal pre-image rollback",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}`),
	}
}

func (c *containedCrashTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayContained }

func (c *containedCrashTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	var in struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(args, &in); err != nil {
		return "", err
	}
	return c.journal.ResolveTargetPath(in.Path)
}

func (c *containedCrashTool) ToolRecovery() *durable.ToolRecovery {
	return &durable.ToolRecovery{
		Prepare: func(ctx context.Context, _ string, args json.RawMessage) (string, error) {
			var in struct {
				Path string `json:"path"`
			}
			if err := json.Unmarshal(args, &in); err != nil {
				return "", err
			}
			return c.journal.PrepareFile(ctx, in.Path)
		},
		Recover: func(ctx context.Context, intent durable.ToolIntent) error {
			if bound, ok := codingtools.BoundMutationTarget(ctx); !ok || bound != intent.CanonicalPath {
				return errors.New("recovery lost canonical mutation lock")
			}
			var in struct {
				Path string `json:"path"`
			}
			if err := json.Unmarshal(intent.Arguments, &in); err != nil {
				return err
			}
			return c.journal.RestoreFileForIntent(ctx, intent.SnapshotRef, in.Path)
		},
		Cleanup: func(_ context.Context, snapRef string) {
			c.journal.CleanupFile(snapRef)
		},
	}
}

func (c *containedCrashTool) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if intent, ok := durable.ToolIntentFromContext(ctx); !ok || intent.CanonicalPath == "" {
		return nil, errors.New("file effect entered before committing its intent")
	} else if bound, ok := codingtools.BoundMutationTarget(ctx); !ok || bound != intent.CanonicalPath {
		return nil, errors.New("file effect entered without its canonical mutation lock")
	}
	var in struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	target := filepath.Join(c.cwd, in.Path)
	if os.Getenv("DURA_E2E_CRASH_ON_EXEC") == "1" {
		if err := os.WriteFile(target, []byte("PARTIAL_CORRUPT"), 0o600); err != nil {
			return nil, err
		}
		fmt.Println("READY_FOR_SIGKILL")
		select {} // wait for real SIGKILL from parent test
	}
	// Verify filejournal rolled back PARTIAL_CORRUPT -> original before replay!
	prev, err := os.ReadFile(target)
	if err != nil {
		return nil, err
	}
	if string(prev) != "original" {
		return nil, fmt.Errorf("expected rollback to 'original' before replay, got %q", string(prev))
	}
	if err := os.WriteFile(target, []byte(in.Content), 0o600); err != nil {
		return nil, err
	}
	return []agent.Block{{Type: "text", Text: "wrote " + in.Content}}, nil
}

// TestE2E1SubprocessHelper is invoked as a real child process for SIGKILL tests.
func TestE2E1SubprocessHelper(t *testing.T) {
	mode := os.Getenv("DURA_E2E1_MODE")
	if mode == "" {
		return // no-op when running normal `go test`
	}
	home := os.Getenv("DURA_E2E1_HOME")
	if home == "" {
		home = t.TempDir()
	}
	t.Setenv("HOME", home)
	ctx := context.Background()
	workDir := os.Getenv("DURA_E2E1_WORKDIR")
	dbPath := os.Getenv("DURA_E2E1_DB")
	journalDir := os.Getenv("DURA_E2E1_JOURNAL")

	switch mode {
	case "contained":
		j, err := filejournal.Open(workDir, journalDir)
		if err != nil {
			t.Fatalf("filejournal.Open: %v", err)
		}
		tool := &containedCrashTool{journal: j, cwd: workDir}
		prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-1",
					Name:      "contained_write",
					Arguments: json.RawMessage(`{"path":"note.txt","content":"FINAL_CLEAN"}`),
				}},
				StopReason: "tool_use",
			}, nil
		}}
		s, err := durablesession.Open(ctx, dbPath, sdk.Config{
			CWD:      workDir,
			Provider: prov,
			Model:    "test-model",
			Tools:    []agent.Tool{tool},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}()
		_ = s.PromptMessageWithKey(ctx, "turn-contained-1", agent.Message{
			Role:    "user",
			Content: []agent.Block{{Type: "text", Text: "write note.txt"}},
		})

	case "window1_subagent":
		prov := &ctxScriptedProvider{fn: func(callCtx context.Context, req agent.Request) (agent.Reply, error) {
			if agent.IdentityFromContext(callCtx).AgentID == "worker-1" {
				fmt.Println("READY_FOR_SIGKILL")
				select {}
			}
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "spawn-1",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"worker-1","sandbox":"workspace-write","prompt":"say hello","wait":true}`),
				}},
				StopReason: "tool_use",
			}, nil
		}}
		treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
			Provider:          prov,
			Model:             "test-model",
			WorkDir:           workDir,
			SessionDB:         dbPath,
			ParentSandboxMode: "danger-full-access",
			MaxDepth:          1,
		})
		s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
			CWD:      workDir,
			Provider: prov,
			Model:    "test-model",
			Tools:    treeMgr.Tools(),
		}, treeMgr.SessionOptions())
		if err != nil {
			t.Fatalf("OpenWithOptions: %v", err)
		}
		defer func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}()
		_ = s.PromptMessageWithKey(ctx, "turn-window1", agent.Message{
			Role:    "user",
			Content: []agent.Block{{Type: "text", Text: "spawn worker"}},
		})
	}
}

// E2E-1A: Real subprocess SIGKILL during ReplayContained tool -> single-lock takeover & auto-resume success.
func TestE2E1_SIGKILLReplayContainedAutoResume(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	notePath := filepath.Join(workDir, "note.txt")
	if err := os.WriteFile(notePath, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(root, "s-contained.sqlite")
	journalDir := filepath.Join(root, "j-contained")

	// 1. Launch real subprocess and SIGKILL it mid-ReplayContained tool execution.
	cmd := exec.Command(os.Args[0], "-test.run=^TestE2E1SubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"DURA_E2E1_MODE=contained",
		"DURA_E2E_CRASH_ON_EXEC=1",
		"DURA_E2E1_WORKDIR="+workDir,
		"DURA_E2E1_DB="+dbPath,
		"DURA_E2E1_JOURNAL="+journalDir,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "READY_FOR_SIGKILL" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("expected READY_FOR_SIGKILL, got %q (err=%v)", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	_ = cmd.Wait()

	// Verify crashed partial state on disk.
	corrupt, err := os.ReadFile(notePath)
	if err != nil || string(corrupt) != "PARTIAL_CORRUPT" {
		t.Fatalf("expected PARTIAL_CORRUPT after SIGKILL, got %q (%v)", corrupt, err)
	}

	// 2. Start durad with a factory providing the matching ReplayContained tool & completion provider.
	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "all done"}},
			StopReason: "stop",
		}, nil
	}}
	j, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	tool := &containedCrashTool{journal: j, cwd: workDir}
	factory := &customToolSessionFactory{
		prov:  prov,
		tools: []agent.Tool{tool},
	}

	// Pre-register the crashed session in daemon.db so durad takes it over on startup.
	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:        "s-contained",
		SessionDB:        dbPath,
		JournalDir:       journalDir,
		CWD:              workDir,
		Source:           "acp",
		State:            daemon.RunStateActive,
		Model:            "test-model",
		ActiveExecMode:   "host",
		BaseTurnKey:      "turn-contained-1",
		ActiveAttemptKey: "turn-contained-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := preStore.Close(); err != nil {
		t.Fatal(err)
	}

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		SessionFactory: factory,
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()

	// 3. Wait for Supervisor auto-resume to complete.
	waitForCondition(t, 3*time.Second, "s-contained completed", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-contained")
		if ok && r.State != daemon.RunStateActive {
			if r.State != daemon.RunStateCompleted {
				evs, _ := d.Store().ListDaemonEvents(ctx, 20, "")
				t.Fatalf("unexpected run state=%s reason=%s err=%s events=%+v", r.State, r.Reason, r.LastError, evs)
			}
			return true
		}
		return false
	})

	finalBytes, err := os.ReadFile(notePath)
	if err != nil || string(finalBytes) != "FINAL_CLEAN" {
		t.Fatalf("note.txt after auto-resume = %q (%v), want FINAL_CLEAN", finalBytes, err)
	}
	run, ok, err := d.Store().GetSupervisedRun(ctx, "s-contained")
	if err != nil || !ok || run.IncidentSeq != 0 {
		t.Fatalf("expected 0 incidents for clean ReplayContained recovery, got ok=%v run=%+v err=%v", ok, run, err)
	}
}

// E2E-1B: Real subprocess SIGKILL during Window-1 first subagent dispatch
// (ActiveTurn=1, LastTurn=0, child DB not yet created) -> NOT misclassified as corrupted,
// recovers cleanly to completion.
func TestE2E1_SIGKILLWindow1FirstSubagentDispatch(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(root, "s-window1.sqlite")

	// 1. Run real subprocess and SIGKILL right before child DB is created.
	cmd := exec.Command(os.Args[0], "-test.run=^TestE2E1SubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"DURA_E2E1_MODE=window1_subagent",
		"DURA_E2E1_HOME="+home,
		"DURA_E2E1_WORKDIR="+workDir,
		"DURA_E2E1_DB="+dbPath,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "READY_FOR_SIGKILL" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("expected READY_FOR_SIGKILL, got %q (err=%v)", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	_ = cmd.Wait()

	// Verify child DB does NOT exist yet on disk, while root dura.subagents has ActiveTurn=1, LastTurn=0.
	childDB := filepath.Join(root, "s-window1.subagents", "worker-1.sqlite")
	if _, statErr := os.Stat(childDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected child DB to not exist yet at Window-1 crash, statErr=%v", statErr)
	}

	// 2. Pre-register root run in daemon.db and start durad.
	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:        "s-window1",
		SessionDB:        dbPath,
		CWD:              workDir,
		Source:           "acp",
		State:            daemon.RunStateActive,
		Model:            "test-model",
		ActiveExecMode:   "host",
		BaseTurnKey:      "turn-window1",
		ActiveAttemptKey: "turn-window1",
	}); err != nil {
		t.Fatal(err)
	}
	_ = preStore.Close()

	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		// Child or root follow-up turn returns clean text completion.
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "window1 recovered"}},
			StopReason: "stop",
		}, nil
	}}
	factory := &subagentOnlySessionFactory{prov: prov}

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		SessionFactory: factory,
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer d.Close()

	waitForCondition(t, 8*time.Second, "s-window1 completed", func() bool {
		r, ok, err := d.Store().GetSupervisedRun(ctx, "s-window1")
		if err != nil {
			t.Fatal(err)
		}
		if ok && (r.State == daemon.RunStateNeedsAttention || r.State == daemon.RunStateFailed) {
			events, err := d.Store().ListDaemonEvents(ctx, 10, "supervisor")
			t.Fatalf("recovery stalled: run=%+v events=%+v err=%v", r, events, err)
		}
		return ok && r.State == daemon.RunStateCompleted
	})

	// Same-DB subagents never create a child SQLite DB; verify worker-1 completed in root DB.
	if _, statErr := os.Stat(childDB); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no separate child SQLite DB, statErr=%v", statErr)
	}
	insp, inspErr := orchestrate.InspectTree(ctx, dbPath, "worker-1")
	if inspErr != nil || len(insp) != 1 || insp[0].LastStatus != "completed" || insp[0].Running {
		t.Fatalf("expected worker-1 completed in root DB, got %+v err=%v", insp, inspErr)
	}
	run, ok, err := d.Store().GetSupervisedRun(ctx, "s-window1")
	if err != nil || !ok || run.IncidentSeq != 0 {
		t.Fatalf("expected 0 incidents for Window-1 recovery, got ok=%v run=%+v err=%v", ok, run, err)
	}
}

// customToolSessionFactory opens sessions with an exact custom tool list so
// recovered tool fingerprints match E2E test tools.
type customToolSessionFactory struct {
	prov  agent.Provider
	tools []agent.Tool
}

func (f *customToolSessionFactory) BuildToolCatalog(_ context.Context, _ daemon.SessionOpenParams) ([]agent.Tool, func() error, error) {
	return f.tools, nil, nil
}

func (f *customToolSessionFactory) OpenSession(ctx context.Context, params daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	cfg := sdk.Config{
		CWD:      params.CWD,
		Provider: f.prov,
		Model:    params.Model,
		Tools:    f.tools,
		Controls: sdk.NewControls(false),
	}
	var ds *durablesession.Session
	var err error
	if params.Owner != nil {
		ds, err = durablesession.OpenWithOwner(ctx, params.Owner, cfg, durablesession.Options{})
	} else {
		ds, err = durablesession.OpenWithOptions(ctx, params.SessionDB, cfg, durablesession.Options{})
	}
	if err != nil {
		return nil, err
	}
	return &thinManagedSession{id: params.SessionID, cwd: params.CWD, path: params.SessionDB, journalDir: params.JournalDir, mode: params.ExecMode, ds: ds}, nil
}

// subagentOnlySessionFactory opens sessions with only orchestrate.TreeManager tools
// (matching TestE2E1SubprocessHelper window1_subagent).
type subagentOnlySessionFactory struct {
	prov agent.Provider
}

func (f *subagentOnlySessionFactory) BuildToolCatalog(_ context.Context, params daemon.SessionOpenParams) ([]agent.Tool, func() error, error) {
	tm := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider:          f.prov,
		Model:             params.Model,
		WorkDir:           params.CWD,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	return tm.Tools(), nil, nil
}

func (f *subagentOnlySessionFactory) BuildToolCandidate(ctx context.Context, name string, params daemon.SessionOpenParams, childConvIDs []string, raw durable.RawInspection) (daemon.ToolCandidate, func() error, error) {
	var closers []func() error
	closeAll := func() error {
		var errs []error
		for i := len(closers) - 1; i >= 0; i-- {
			errs = append(errs, closers[i]())
		}
		return errors.Join(errs...)
	}
	cfg := orchestrate.TreeConfig{
		Provider: f.prov, Model: params.Model, WorkDir: params.CWD, SessionDB: params.SessionDB, JournalDir: orchestrate.DefaultJournalDir(params.SessionDB),
		ParentSandboxMode: "danger-full-access", MaxDepth: 1,
	}
	if len(childConvIDs) > 0 {
		journal, err := filejournal.Open(params.CWD, orchestrate.DefaultJournalDir(params.SessionDB))
		if err != nil {
			return daemon.ToolCandidate{}, nil, err
		}
		cfg.Journal = journal
	}
	tm := orchestrate.NewTreeManager(cfg)
	cand := daemon.ToolCandidate{Name: name, Tools: tm.Tools()}
	if len(childConvIDs) == 0 {
		return cand, nil, nil
	}
	records, err := orchestrate.DecodeSubagentRecords(raw.Documents)
	if err != nil {
		_ = closeAll()
		return daemon.ToolCandidate{}, nil, err
	}
	cand.ChildTools = make(map[string][]agent.Tool, len(childConvIDs))
	for _, cid := range childConvIDs {
		_, ok := records[cid]
		if !ok {
			continue
		}
		ct, closer, err := tm.BuildChildToolCatalog(ctx, records, cid)
		if err != nil {
			_ = closeAll()
			return daemon.ToolCandidate{}, nil, err
		}
		if closer != nil {
			closers = append(closers, closer)
		}
		cand.ChildTools[cid] = ct
	}
	return cand, closeAll, nil
}

func (f *subagentOnlySessionFactory) OpenSession(ctx context.Context, params daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	tm := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider:          f.prov,
		Model:             params.Model,
		WorkDir:           params.CWD,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	cfg := sdk.Config{
		CWD:      params.CWD,
		Provider: f.prov,
		Model:    params.Model,
		Tools:    tm.Tools(),
		Controls: sdk.NewControls(false),
	}
	var ds *durablesession.Session
	var err error
	if params.Owner != nil {
		ds, err = durablesession.OpenWithOwner(ctx, params.Owner, cfg, tm.SessionOptions())
	} else {
		ds, err = durablesession.OpenWithOptions(ctx, params.SessionDB, cfg, tm.SessionOptions())
	}
	if err != nil {
		return nil, err
	}
	return &thinManagedSession{id: params.SessionID, cwd: params.CWD, path: params.SessionDB, journalDir: params.JournalDir, mode: params.ExecMode, ds: ds}, nil
}

type thinManagedSession struct {
	id, cwd, path, journalDir, mode string
	ds                              *durablesession.Session
}

func (s *thinManagedSession) ID() string                  { return s.id }
func (s *thinManagedSession) CWD() string                 { return s.cwd }
func (s *thinManagedSession) Path() string                { return s.path }
func (s *thinManagedSession) JournalDir() string          { return s.journalDir }
func (s *thinManagedSession) Model() string               { return s.ds.Model() }
func (s *thinManagedSession) ExecMode() string            { return s.mode }
func (s *thinManagedSession) SandboxPolicyJSON() string   { return "" }
func (s *thinManagedSession) Messages() []agent.Message   { return s.ds.Messages() }
func (s *thinManagedSession) Entries() []transcript.Entry { return s.ds.Entries() }
func (s *thinManagedSession) Head() string                { return s.ds.Head() }
func (s *thinManagedSession) Fork(ctx context.Context, entryID string) error {
	return s.ds.Fork(ctx, entryID)
}
func (s *thinManagedSession) Snapshot() acp.SessionSnapshot {
	return acp.SessionSnapshot{
		Modes:  &acp.SessionModeState{CurrentModeID: s.mode},
		Models: &acp.SessionModelState{CurrentModelID: s.ds.Model()},
	}
}
func (s *thinManagedSession) SetModel(_ context.Context, m string) (acp.SessionSnapshot, error) {
	return s.Snapshot(), s.ds.SetModel(m)
}
func (s *thinManagedSession) SetThinking(_ context.Context, _ string) (acp.SessionSnapshot, error) {
	return s.Snapshot(), nil
}
func (s *thinManagedSession) PrepareModeSwitch(_ context.Context, mode string) (*daemon.PreparedModeSwitch, error) {
	return &daemon.PreparedModeSwitch{Mode: mode}, nil
}
func (s *thinManagedSession) PreparePolicySwitch(_ context.Context, patch policy.PolicyPatch) (*daemon.PreparedModeSwitch, error) {
	mode := s.mode
	if patch.SandboxMode != nil {
		mode = string(*patch.SandboxMode)
	}
	return &daemon.PreparedModeSwitch{Mode: mode}, nil
}
func (s *thinManagedSession) CommitModeSwitch(_ context.Context, p *daemon.PreparedModeSwitch, before func() error, after func(error) error) (acp.SessionSnapshot, error) {
	if before != nil {
		if err := before(); err != nil {
			return acp.SessionSnapshot{}, err
		}
	}
	prev := s.mode
	s.mode = p.Mode
	if after != nil {
		if err := after(nil); err != nil {
			s.mode = prev
			return acp.SessionSnapshot{}, err
		}
	}
	return s.Snapshot(), nil
}
func (s *thinManagedSession) PromptMessageWithKey(ctx context.Context, k string, m agent.Message) error {
	return s.ds.PromptMessageWithKey(ctx, k, m)
}
func (s *thinManagedSession) RetryFailedTurn(ctx context.Context, base, next string) error {
	return s.ds.RetryFailedTurn(ctx, base, next)
}
func (s *thinManagedSession) Resume(ctx context.Context) error { return s.ds.Resume(ctx) }
func (s *thinManagedSession) WaitForBackgroundIdle(ctx context.Context) error {
	return s.ds.WaitForBackgroundIdle(ctx)
}
func (s *thinManagedSession) HasBackgroundWork(ctx context.Context) (bool, error) {
	return s.ds.HasBackgroundWork(ctx)
}
func (s *thinManagedSession) Tasks(ctx context.Context) (sdk.TaskList, error) {
	return s.ds.Tasks(ctx)
}
func (s *thinManagedSession) SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error) {
	return s.ds.SignalTask(ctx, taskID, key, value)
}
func (s *thinManagedSession) Abort() { s.ds.Abort() }
func (s *thinManagedSession) Subscribe(fn func(agent.Event)) func() {
	return s.ds.Subscribe(fn)
}
func (s *thinManagedSession) Close() error { return s.ds.Close() }
func (s *thinManagedSession) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	return s.ds.CloseRetainingOwnership()
}

// Ensure imports stay clean for acp/memory/net in shared helpers.
var (
	_ = memory.ErrWriterLocked
	_ = net.ErrClosed
)
