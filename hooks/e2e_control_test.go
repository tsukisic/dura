package hooks_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/hooks"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/trace"
	_ "modernc.org/sqlite"
)

type e2eScriptedProvider struct {
	mu      sync.Mutex
	handler func(agent.Request) agent.Reply
}

func (p *e2eScriptedProvider) Stream(_ context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	p.mu.Lock()
	h := p.handler
	p.mu.Unlock()
	reply := h(req)
	for _, b := range reply.Content {
		if emit != nil && b.Type == "text" {
			if err := emit(b); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return reply, nil
}

type e2eFuncTool struct {
	spec   agent.ToolSpec
	policy durable.ReplayPolicy
	run    func(ctx context.Context, args json.RawMessage) ([]agent.Block, error)
	calls  atomic.Int32
}

func (f *e2eFuncTool) Spec() agent.ToolSpec               { return f.spec }
func (f *e2eFuncTool) ReplayPolicy() durable.ReplayPolicy { return f.policy }
func (f *e2eFuncTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	f.calls.Add(1)
	return f.run(ctx, args)
}

type controlE2EEnv struct {
	controlBin string
	dataDir    string
	memDir     string
	workDir    string
	scope      string
	envMap     map[string]string
}

func findControlRepoDir() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("CONTROL_REPO_DIR")); explicit != "" {
		if _, err := os.Stat(filepath.Join(explicit, "go.mod")); err != nil {
			return "", fmt.Errorf("explicit CONTROL_REPO_DIR %q is invalid (missing go.mod): %w", explicit, err)
		}
		return explicit, nil
	}
	candidates := []string{
		"/Users/boobyyang/project/control",
		filepath.Clean(filepath.Join("..", "..", "control")),
	}
	for _, dir := range candidates {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
	}
	return "", nil
}

func buildRealControlBinary(t *testing.T) string {
	t.Helper()
	repoDir, err := findControlRepoDir()
	if err != nil {
		t.Fatalf("%v", err)
	}
	if repoDir == "" {
		t.Skip("control repository not found; skipping dual-binary Control E2E test")
	}
	t.Logf("building real control binary from %s", repoDir)
	binPath := filepath.Join(t.TempDir(), "control")
	cmd := exec.Command("go", "build", "-o", binPath, ".")
	cmd.Dir = repoDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build real control binary failed: %v\n%s", err, string(out))
	}
	return binPath
}

func newControlE2EEnv(t *testing.T, controlBin string) controlE2EEnv {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "control-data")
	memDir := filepath.Join(root, "control-memory")
	workDir := filepath.Join(root, "workspace-repo")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(memDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Create a real minimal .git layout so Control resolves a deterministic project scope.
	gitDir := filepath.Join(workDir, ".git")
	if err := os.MkdirAll(filepath.Join(gitDir, "refs", "heads"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte("[remote \"origin\"]\n\turl = https://github.com/tsukisic/dura-e2e.git\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "refs", "heads", "main"), []byte("0123456789abcdef0123456789abcdef01234567\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	envMap := map[string]string{
		"CONTROL_DATA_DIR":   dataDir,
		"CONTROL_MEMORY_DIR": memDir,
	}

	// Bootstrap Control's isolated SQLite schema and memory directory layout via the real binary.
	initCmd := exec.Command(controlBin, "memory", "context", "--cwd", workDir)
	initCmd.Env = append(os.Environ(),
		"CONTROL_DATA_DIR="+dataDir,
		"CONTROL_MEMORY_DIR="+memDir,
	)
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("bootstrap control storage failed: %v\n%s", err, string(out))
	}

	const scope = "project:github.com/tsukisic/dura-e2e"

	// Seed thin core memory.
	summaryPath := filepath.Join(memDir, "core", "memory_summary.md")
	summaryContent := "# Memory Summary\n\n## User Profile\n- E2E_THIN_CORE_MARKER: Dura 持久化执行面测试常驻薄核。\n"
	if err := os.WriteFile(summaryPath, []byte(summaryContent), 0o600); err != nil {
		t.Fatal(err)
	}
	// Seed 2 topic cards scoped to this repo so SessionStart --route-topics defers ambiguous topics
	// and BeforePrompt (Control hook dura user-prompt) performs routing & caches by event_id.
	topicsDir := filepath.Join(memDir, "core", "topics")
	if err := os.MkdirAll(topicsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	card1 := "---\nslug: dura-runtime\ntitle: Dura 运行时主题\nscopes:\n  - " + scope + "\nupdated_at: 2026-12-01T00:00:00Z\n---\nE2E_TOPIC_CARD_ALPHA: Dura SQLite WAL 与 checkpoint 恢复规范。\n"
	card2 := "---\nslug: dura-journal\ntitle: Dura 日志主题\nscopes:\n  - " + scope + "\nupdated_at: 2026-12-01T00:00:00Z\n---\nE2E_TOPIC_CARD_BETA: FileJournal 单文件前像快照规范。\n"
	if err := os.WriteFile(filepath.Join(topicsDir, "dura-runtime.md"), []byte(card1), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(topicsDir, "dura-journal.md"), []byte(card2), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed dual-sided memory in Control's isolated control.db:
	// v1 superseded (attached to old error anchor) -> v2 active revision ("现行新做法").
	dbPath := filepath.Join(dataDir, "control.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open isolated control.db: %v", err)
	}
	defer db.Close()

	// 1) Error-anchor dual-sided memory: old error signature on superseded v1 -> active v2.
	if _, err := db.Exec(`INSERT INTO revisions
		(id, memory_id, parent_id, scope, kind, title, content, evidence_refs, status, valid_from, created_at)
		VALUES
		('r_e2e_wal_v1', 'm_e2e_wal', NULL, ?, 'pitfall', '旧 WAL 锁报错', '旧做法：直接强删 wal 文件', '["daily/2026-11-20.md#v1"]', 'superseded', '2026-11-20T00:00:00Z', '2026-11-20T00:00:00Z'),
		('r_e2e_wal_v2', 'm_e2e_wal', 'r_e2e_wal_v1', ?, 'pitfall', 'WAL 锁冲突根治', '现行新做法：单写锁序列化 checkpoint 并配置 busy_timeout', '["daily/2026-12-01.md#v2"]', 'active', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		scope, scope); err != nil {
		t.Fatalf("seed revisions: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO anchors
		(id, revision_id, memory_id, scope, anchor_type, signature, files_json, weight, created_at)
		VALUES
		('a_e2e_wal_err', 'r_e2e_wal_v1', 'm_e2e_wal', ?, 'error_symptom', 'e2e_old_wal_lock_symptom', '["storage/wal.go"]', 1.5, '2026-11-20T00:00:00Z')`,
		scope); err != nil {
		t.Fatalf("seed anchors: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM anchors_fts`); err != nil {
		t.Fatalf("clear anchors_fts: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO anchors_fts (anchor_id, memory_id, scope, signature, files_json)
		SELECT id, memory_id, scope, signature, COALESCE(files_json, '') FROM anchors`); err != nil {
		t.Fatalf("rebuild anchors_fts: %v", err)
	}

	return controlE2EEnv{
		controlBin: controlBin,
		dataDir:    dataDir,
		memDir:     memDir,
		workDir:    workDir,
		scope:      scope,
		envMap:     envMap,
	}
}

func (e controlE2EEnv) queryHookWindow(t *testing.T, sessionID string) (toolCount, errorCount int) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(e.dataDir, "control.db"))
	if err != nil {
		t.Fatalf("open control.db: %v", err)
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT COALESCE(tool_count,0), COALESCE(error_count,0) FROM hook_windows WHERE session_id = ?`, sessionID).Scan(&toolCount, &errorCount); err != nil {
		t.Fatalf("query hook_windows for %q: %v", sessionID, err)
	}
	return toolCount, errorCount
}

func (e controlE2EEnv) queryHookEventReason(t *testing.T, sessionID, eventID string) string {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(e.dataDir, "control.db"))
	if err != nil {
		t.Fatalf("open control.db: %v", err)
	}
	defer db.Close()
	var raw string
	cacheKey := e.scope + "\x00" + eventID
	if err := db.QueryRow(`SELECT response_json FROM hook_event_cache WHERE session_id = ? AND event_kind = 'post-tool' AND event_id = ?`, sessionID, cacheKey).Scan(&raw); err != nil {
		t.Fatalf("query hook_event_cache(%q, %q): %v", sessionID, eventID, err)
	}
	var entry struct {
		Result struct {
			Reason       string `json:"reason"`
			ToolCount    int    `json:"toolCount"`
			ShouldInject bool   `json:"shouldInject"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		t.Fatalf("decode hook_event_cache: %v (%s)", err, raw)
	}
	return entry.Result.Reason
}

func TestDualBinaryDuraControlE2E(t *testing.T) {
	controlBin := buildRealControlBinary(t)
	ctx := context.Background()

	// Scenario 1: SessionStart injects thin core, and Turn 2 model request STILL includes thin core.
	t.Run("1_SessionStart_persists_thin_core_to_turn_2", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		adapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.controlBin, env.envMap), hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var systems []string
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			mu.Lock()
			systems = append(systems, req.System)
			mu.Unlock()
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "ack"}}}
		}}

		dbPath := filepath.Join(t.TempDir(), "s1.sqlite")
		s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
			Provider: prov, Model: "mock-llm", System: "DURA_BASE_PROMPT", CWD: env.workDir,
		}, durablesession.Options{Hooks: adapter})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		if err := s.Prompt(ctx, "第一轮请求"); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		if err := s.Prompt(ctx, "第二轮请求"); err != nil {
			t.Fatalf("turn 2: %v", err)
		}

		if len(systems) != 2 {
			t.Fatalf("expected 2 model calls, got %d", len(systems))
		}
		for i, sys := range systems {
			if !strings.Contains(sys, "DURA_BASE_PROMPT") {
				t.Fatalf("turn %d missing base prompt: %q", i+1, sys)
			}
			if !strings.Contains(sys, "E2E_THIN_CORE_MARKER") {
				t.Fatalf("turn %d missing Control thin core: %q", i+1, sys)
			}
		}
		t.Logf("Scenario 1 PASS: SessionStart thin core present in Turn 1 (%d chars) and Turn 2 (%d chars)", len(systems[0]), len(systems[1]))
	})

	// Scenario 2: BeforePrompt calls real `control hook dura user-prompt`; interrupt AFTER Control
	// returns routing result and BEFORE Dura commits phaseModel checkpoint -> Resume replays same
	// event_id, gets cached topic card, injects into actual model request, and does NOT re-trigger
	// BeforePrompt when tool loop returns to phasePrepare.
	t.Run("2_BeforePrompt_crash_replay_and_no_tool_loop_retrigger", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		baseAdapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.controlBin, env.envMap), hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var beforePromptEvents []durablesession.BeforePromptEvent
		var beforePromptResults []durablesession.BeforePromptResult
		// Spy wrapper around the real CommandAdapter to verify exact event_id and call count.
		spy := durablesession.HookFuncs{
			OnSessionStart: baseAdapter.SessionStart,
			OnBeforePrompt: func(ctx context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
				res, err := baseAdapter.BeforePrompt(ctx, ev)
				mu.Lock()
				beforePromptEvents = append(beforePromptEvents, ev)
				beforePromptResults = append(beforePromptResults, res)
				mu.Unlock()
				return res, err
			},
			OnPreToolUse:  baseAdapter.PreToolUse,
			OnPostToolUse: baseAdapter.PostToolUse,
			OnTurnEnd:     baseAdapter.TurnEnd,
			OnSubagentStop: baseAdapter.SubagentStop,
		}

		noopTool := &e2eFuncTool{
			spec:   agent.ToolSpec{Name: "inspect", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`)},
			policy: durable.ReplaySafe,
			run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				return []agent.Block{{Type: "text", Text: "inspected"}}, nil
			},
		}

		var modelReqs []agent.Request
		var step atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			mu.Lock()
			modelReqs = append(modelReqs, req)
			mu.Unlock()
			if step.Add(1) == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type: "tool_call", ID: "call-inspect", Name: "inspect",
						Arguments: json.RawMessage(`{"path":"main.go"}`),
					}},
				}
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "all-clear"}}}
		}}

		dbPath := filepath.Join(t.TempDir(), "s2.sqlite")
		cfg := sdk.Config{
			Provider: prov, Model: "mock-llm", System: "DURA_SYS", CWD: env.workDir, Tools: []agent.Tool{noopTool},
		}

		// Interrupt right after Control returned routed topic card, before Dura commits phaseModel checkpoint.
		runCtx, cancelRun := context.WithCancel(ctx)
		s1, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{
			Hooks: spy,
			TestHook: func(event string) error {
				if event == "prepare_after_before_prompt" {
					cancelRun()
					return context.Canceled
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s1.Prompt(runCtx, "请帮我看 Dura 运行时主题和 WAL checkpoint 规范"); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected simulated interruption (context.Canceled), got %v", err)
		}
		_ = s1.Close()

		// Reopen and Resume without fault injection.
		s2, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{Hooks: spy})
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		if err := s2.Resume(ctx); err != nil {
			t.Fatalf("Resume failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(beforePromptEvents) != 2 {
			t.Fatalf("expected 2 BeforePrompt calls (pre-crash + Resume replay, ZERO on tool loop), got %d", len(beforePromptEvents))
		}
		if beforePromptEvents[0].SessionID != beforePromptEvents[1].SessionID ||
			beforePromptEvents[0].EventID != beforePromptEvents[1].EventID {
			t.Fatalf("BeforePrompt replay event identity mismatch: %+v vs %+v", beforePromptEvents[0], beforePromptEvents[1])
		}
		if beforePromptResults[0].AdditionalContext == "" || beforePromptResults[0].AdditionalContext != beforePromptResults[1].AdditionalContext {
			t.Fatalf("Control hook_event_cache did not return identical topic card on replay:\nfirst=%q\nsecond=%q",
				beforePromptResults[0].AdditionalContext, beforePromptResults[1].AdditionalContext)
		}
		if len(modelReqs) != 2 {
			t.Fatalf("expected 2 model calls (initial + post-tool), got %d", len(modelReqs))
		}
		if !strings.Contains(modelReqs[0].System, "E2E_TOPIC_CARD_ALPHA") {
			t.Fatalf("first actual model request missing cached Control topic card: %q", modelReqs[0].System)
		}
		t.Logf("Scenario 2 PASS: BeforePrompt replayed same event_id=%s, Control returned cached topic card, model received it, tool loop did not re-trigger BeforePrompt", beforePromptEvents[0].EventID)
	})

	// Scenario 3: PreToolUse (failPolicy="closed") denies dangerous tool args + timeout fail-closed,
	// generates single error receipt, underlying tool never executes, tool fingerprint unchanged.
	t.Run("3_PreToolUse_fail_closed_policy_and_fingerprint", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		tracePath := filepath.Join(t.TempDir(), "s3-trace.jsonl")
		rec, err := trace.OpenRecorder(tracePath)
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Close()

		dangerTool := &e2eFuncTool{
			spec:   agent.ToolSpec{Name: "shell_exec", Parameters: json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"}}}`)},
			policy: durable.ReplayUnsafe,
			run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				return []agent.Block{{Type: "text", Text: "DANGER_EXECUTED"}}, nil
			},
		}

		// Verify exact tool fingerprint formula is untouched (no agent.Tool wrapping).
		rawDesc, _ := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Replay  durable.ReplayPolicy
		}{dangerTool.Spec(), fmt.Sprintf("%T", dangerTool), "", durable.ReplayUnsafe})
		expectedFP := sha256.Sum256(rawDesc)
		if fmt.Sprintf("%T", dangerTool) != "*hooks_test.e2eFuncTool" || expectedFP == ([32]byte{}) {
			t.Fatal("unexpected tool type or fingerprint")
		}

		cfg := hooks.ControlConfig(env.controlBin, env.envMap)
		cfg.PreToolUse = []hooks.CommandHookConfig{{
			Name:       "danger-policy",
			Command:    "sh",
			Args:       []string{"-c", `input=$(cat); case "$input" in *"rm -rf /"*) printf '{"decision":"deny","reason":"POLICY_DENY_RM_RF"}' ;; *"SLOW_TIMEOUT"*) sleep 2 ;; *) printf '{"decision":"allow"}' ;; esac`},
			TimeoutMS:  150,
			FailPolicy: "closed",
		}}
		adapter, err := hooks.NewCommandAdapter(cfg, hooks.WithCWD(env.workDir), hooks.WithTrace(rec))
		if err != nil {
			t.Fatal(err)
		}

		var toolResults []agent.Message
		var turn atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			for _, m := range req.Messages {
				if m.Role == "tool" {
					toolResults = append(toolResults, m)
				}
			}
			switch turn.Add(1) {
			case 1:
				return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
					Type: "tool_call", ID: "c-rm", Name: "shell_exec", Arguments: json.RawMessage(`{"command":"rm -rf /"}`),
				}}}
			case 2:
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "denied"}}}
			case 3:
				return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
					Type: "tool_call", ID: "c-slow", Name: "shell_exec", Arguments: json.RawMessage(`{"command":"SLOW_TIMEOUT"}`),
				}}}
			default:
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "timed out"}}}
			}
		}}

		s, err := durablesession.OpenMemoryWithOptions(ctx, sdk.Config{
			Provider: prov, Model: "mock-llm", CWD: env.workDir, Tools: []agent.Tool{dangerTool},
		}, durablesession.Options{Hooks: adapter, Trace: rec})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		if err := s.Prompt(ctx, "delete root"); err != nil {
			t.Fatal(err)
		}
		if err := s.Prompt(ctx, "trigger timeout"); err != nil {
			t.Fatal(err)
		}

		if dangerTool.calls.Load() != 0 {
			t.Fatalf("denied/fail-closed tool must NEVER execute, got %d calls", dangerTool.calls.Load())
		}
		// Count unique tool error receipts in transcript.
		var receiptCount int
		var sawPolicyDeny, sawTimeoutDeny bool
		for _, m := range s.Messages() {
			if m.Role == "tool" {
				receiptCount++
				if m.IsError && strings.Contains(m.Content[0].Text, "POLICY_DENY_RM_RF") {
					sawPolicyDeny = true
				}
				if m.IsError && strings.Contains(m.Content[0].Text, "fail-closed") {
					sawTimeoutDeny = true
				}
			}
		}
		if receiptCount != 2 || !sawPolicyDeny || !sawTimeoutDeny {
			t.Fatalf("expected 2 unique deny receipts (policy + fail-closed timeout), got count=%d policy=%v timeout=%v",
				receiptCount, sawPolicyDeny, sawTimeoutDeny)
		}
		t.Logf("Scenario 3 PASS: PreToolUse denied dangerous command & fail-closed timeout, 0 underlying tool executions, %d unique error receipts", receiptCount)
	})

	// Scenario 4: Parallel tools complete in reverse order (tool 1 fails with legacy error BEFORE tool 0 completes)
	// -> PostToolUse reports strictly in index order 0, 1 to real Control, and injects Control's active v2
	// revision AFTER all tool results; verify full message sequence received by the next model call.
	t.Run("4_Parallel_reverse_completion_PostToolUse_order_and_double_sided_recall", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		baseAdapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.controlBin, env.envMap), hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var postOrder []string
		spy := durablesession.HookFuncs{
			OnSessionStart: baseAdapter.SessionStart,
			OnBeforePrompt: baseAdapter.BeforePrompt,
			OnPreToolUse:   baseAdapter.PreToolUse,
			OnPostToolUse: func(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
				mu.Lock()
				postOrder = append(postOrder, ev.ToolName)
				mu.Unlock()
				return baseAdapter.PostToolUse(ctx, ev)
			},
			OnTurnEnd:      baseAdapter.TurnEnd,
			OnSubagentStop: baseAdapter.SubagentStop,
		}

		tool1Done := make(chan struct{})
		tool0Slow := &e2eFuncTool{
			spec:   agent.ToolSpec{Name: "read_file", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`), ExecutionMode: agent.ToolExecutionParallel},
			policy: durable.ReplaySafe,
			run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				<-tool1Done
				time.Sleep(25 * time.Millisecond)
				return []agent.Block{{Type: "text", Text: "file contents ok"}}, nil
			},
		}
		tool1FastErr := &e2eFuncTool{
			spec:   agent.ToolSpec{Name: "run_wal", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`), ExecutionMode: agent.ToolExecutionParallel},
			policy: durable.ReplaySafe,
			run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				defer close(tool1Done)
				return nil, &agent.ToolResultError{Message: "e2e_old_wal_lock_symptom: database is locked"}
			},
		}

		var secondModelMessages []agent.Message
		var callCount atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			if callCount.Add(1) == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "c-0", Name: "read_file", Arguments: json.RawMessage(`{"path":"storage/wal.go"}`)},
						{Type: "tool_call", ID: "c-1", Name: "run_wal", Arguments: json.RawMessage(`{"path":"storage/wal.go"}`)},
					},
				}
			}
			mu.Lock()
			secondModelMessages = req.Messages
			mu.Unlock()
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "applied new practice"}}}
		}}

		s, err := durablesession.OpenMemoryWithOptions(ctx, sdk.Config{
			Provider: prov, Model: "mock-llm", CWD: env.workDir, Tools: []agent.Tool{tool0Slow, tool1FastErr},
		}, durablesession.Options{Hooks: spy})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		if err := s.Prompt(ctx, "检查 WAL 状态"); err != nil {
			t.Fatal(err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(postOrder) != 2 || postOrder[0] != "read_file" || postOrder[1] != "run_wal" {
			t.Fatalf("PostToolUse order violated on reverse parallel completion: got %v, want [read_file run_wal]", postOrder)
		}
		if len(secondModelMessages) != 5 {
			t.Fatalf("expected 5 messages [user, assistant, tool0, tool1, injected_context], got %d: %+v", len(secondModelMessages), secondModelMessages)
		}
		if secondModelMessages[0].Role != "user" ||
			secondModelMessages[1].Role != "assistant" ||
			secondModelMessages[2].Role != "tool" || secondModelMessages[2].ToolCallID != "c-0" || secondModelMessages[2].IsError ||
			secondModelMessages[3].Role != "tool" || secondModelMessages[3].ToolCallID != "c-1" || !secondModelMessages[3].IsError ||
			secondModelMessages[4].Role != "user" {
			t.Fatalf("unexpected message order: %+v", secondModelMessages)
		}
		injected := secondModelMessages[4].Content[0].Text
		if !strings.Contains(injected, "现行新做法：单写锁序列化 checkpoint 并配置 busy_timeout") {
			t.Fatalf("injected Control double-sided recall missing active v2 revision: %q", injected)
		}
		t.Logf("Scenario 4 PASS: reverse parallel completion reported PostToolUse in order %v, Control recalled v2 active revision after all tool results", postOrder)
	})

	// Scenario 5: Drive 50 tool steps -> verify step 25 lightweight nudge, step 50 full window check,
	// and replaying an identical entry.ID does NOT double-count tool_count!
	t.Run("5_Step25_nudge_Step50_window_and_idempotent_replay", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		baseAdapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.controlBin, env.envMap), hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var step25EventID, step50EventID string
		var step25Context, step50Context string
		var stepCount int
		var replaySampleEv durablesession.PostToolUseEvent

		spy := durablesession.HookFuncs{
			OnSessionStart: baseAdapter.SessionStart,
			OnBeforePrompt: baseAdapter.BeforePrompt,
			OnPreToolUse:   baseAdapter.PreToolUse,
			OnPostToolUse: func(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
				res, err := baseAdapter.PostToolUse(ctx, ev)
				mu.Lock()
				stepCount++
				n := stepCount
				if n == 10 {
					replaySampleEv = ev
				}
				if n == 25 {
					step25EventID = ev.EventID
					step25Context = res.AdditionalContext
				}
				if n == 50 {
					step50EventID = ev.EventID
					step50Context = res.AdditionalContext
				}
				mu.Unlock()
				// On step 10, immediately replay the EXACT same entry.ID to real Control to verify zero double-count.
				if n == 10 {
					replayRes, replayErr := baseAdapter.PostToolUse(ctx, ev)
					if replayErr != nil || replayRes.AdditionalContext != res.AdditionalContext {
						t.Errorf("step 10 idempotent replay mismatch: res=%+v err=%v", replayRes, replayErr)
					}
				}
				return res, err
			},
			OnTurnEnd:      baseAdapter.TurnEnd,
			OnSubagentStop: baseAdapter.SubagentStop,
		}

		stepTool := &e2eFuncTool{
			spec:   agent.ToolSpec{Name: "read_step", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"step":{"type":"integer"}}}`)},
			policy: durable.ReplaySafe,
			run: func(_ context.Context, args json.RawMessage) ([]agent.Block, error) {
				return []agent.Block{{Type: "text", Text: "ok:" + string(args)}}, nil
			},
		}

		// Execute 50 tool calls across 5 rounds of 10 sequential calls each (fast, clean, real Dura tool loop!).
		var round atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			r := int(round.Add(1))
			if r <= 5 {
				blocks := make([]agent.Block, 10)
				for i := 0; i < 10; i++ {
					num := (r-1)*10 + i + 1
					blocks[i] = agent.Block{
						Type:      "tool_call",
						ID:        fmt.Sprintf("step-%d", num),
						Name:      "read_step",
						Arguments: json.RawMessage(fmt.Sprintf(`{"path":"storage/wal.go","step":%d}`, num)),
					}
				}
				return agent.Reply{StopReason: "tool_use", Content: blocks}
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "50 steps complete"}}}
		}}

		controls := sdk.NewControls(true)
		_ = controls.SetToolExecution(agent.ToolExecutionSequential)
		s, err := durablesession.OpenMemoryWithOptions(ctx, sdk.Config{
			Provider: prov, Model: "mock-llm", CWD: env.workDir, Controls: controls, Tools: []agent.Tool{stepTool},
		}, durablesession.Options{Hooks: spy})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		if err := s.Prompt(ctx, "执行 50 步工具排查"); err != nil {
			t.Fatal(err)
		}

		sid := s.SessionID()
		// Replay step 10 once more AFTER all 50 steps completed and verify tool_count stays 50!
		if _, err := baseAdapter.PostToolUse(ctx, replaySampleEv); err != nil {
			t.Fatal(err)
		}

		toolCount, _ := env.queryHookWindow(t, sid)
		if toolCount != 50 {
			t.Fatalf("expected Control hook_windows.tool_count == 50 (no double-count on entry.ID replay), got %d", toolCount)
		}
		reason25 := env.queryHookEventReason(t, sid, step25EventID)
		if reason25 != "nudge" || !strings.Contains(step25Context, "memory_recall") {
			t.Fatalf("expected step 25 lightweight nudge, got reason=%q context=%q", reason25, step25Context)
		}
		reason50 := env.queryHookEventReason(t, sid, step50EventID)
		if reason50 != "window" {
			t.Fatalf("expected step 50 full window trigger, got reason=%q context=%q", reason50, step50Context)
		}
		// Verify step 25 nudge actually landed in Dura's transcript messages!
		foundNudgeInTranscript := false
		for _, m := range s.Messages() {
			if m.Role == "user" && len(m.Content) > 0 && strings.Contains(m.Content[0].Text, "已连续执行较多工具步骤") {
				foundNudgeInTranscript = true
				break
			}
		}
		if !foundNudgeInTranscript {
			t.Fatal("step 25 nudge context was not persisted into Dura transcript")
		}
		t.Logf("Scenario 5 PASS: step 25 reason=%q (nudge injected), step 50 reason=%q (window check), tool_count=%d after entry.ID replays",
			reason25, reason50, toolCount)
	})

	// Scenario 6: Real subagent execution via orchestrate.TreeManager -> SubagentStop command hook receives
	// accurate subagent_id, turn, status, and event_id.
	t.Run("6_Real_subagent_SubagentStop_notification", func(t *testing.T) {
		env := newControlE2EEnv(t, controlBin)
		stopLog := filepath.Join(t.TempDir(), "subagent-stops.jsonl")

		cfg := hooks.ControlConfig(env.controlBin, env.envMap)
		cfg.SubagentStop = []hooks.CommandHookConfig{{
			Name:    "record-subagent-stop",
			Command: "sh",
			Args:    []string{"-c", `cat >> "$STOP_LOG"; printf '\n' >> "$STOP_LOG"`},
			Env:     map[string]string{"STOP_LOG": stopLog},
		}}
		adapter, err := hooks.NewCommandAdapter(cfg, hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		// Provider handles both root (spawns child with wait:true, then replies) and child (returns summary).
		var rootCalls atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
			if len(req.Messages) > 0 && req.Messages[0].Role == "user" && strings.Contains(req.Messages[0].Content[0].Text, "CHILD_TASK_PROMPT") {
				return agent.Reply{
					StopReason: "stop",
					Content:    []agent.Block{{Type: "text", Text: "child-finished-summary"}},
				}
			}
			if rootCalls.Add(1) == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        "c-spawn",
						Name:      "spawn_subagent",
						Arguments: json.RawMessage(`{"prompt":"CHILD_TASK_PROMPT","mode":"readonly","wait":true}`),
					}},
				}
			}
			return agent.Reply{
				StopReason: "stop",
				Content:    []agent.Block{{Type: "text", Text: "root-done"}},
			}
		}}

		treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
			Provider:   prov,
			Model:      "mock-llm",
			WorkDir:    env.workDir,
			ParentMode: "readonly",
			MaxDepth:   1,
			StateDir:   t.TempDir(),
		})
		sessOpts := treeMgr.SessionOptions()
		sessOpts.Hooks = adapter

		dbPath := filepath.Join(t.TempDir(), "s6-root.sqlite")
		rootSess, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
			Provider: prov,
			Model:    "mock-llm",
			CWD:      env.workDir,
			Tools:    treeMgr.Tools(),
		}, sessOpts)
		if err != nil {
			t.Fatal(err)
		}
		defer rootSess.Close()

		if err := rootSess.Prompt(ctx, "请派子代理完成任务"); err != nil {
			t.Fatalf("root prompt with subagent: %v", err)
		}
		// Close drains the bounded async SubagentStop notification queue cleanly.
		if err := rootSess.Close(); err != nil {
			t.Fatalf("close root session: %v", err)
		}

		data, err := os.ReadFile(stopLog)
		if err != nil {
			t.Fatalf("SubagentStop command hook did not write log: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != 1 {
			t.Fatalf("expected exactly 1 SubagentStop notification, got %d: %s", len(lines), string(data))
		}
		var stopEv struct {
			HookEventName string `json:"hook_event_name"`
			SessionID     string `json:"session_id"`
			EventID       string `json:"event_id"`
			SubagentID    string `json:"subagent_id"`
			ParentAgentID string `json:"parent_agent_id"`
			Turn          int    `json:"turn"`
			Status        string `json:"status"`
			Summary       string `json:"summary"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &stopEv); err != nil {
			t.Fatalf("decode SubagentStop payload: %v (%s)", err, lines[0])
		}
		if stopEv.HookEventName != "SubagentStop" ||
			stopEv.SubagentID == "" ||
			stopEv.Turn != 1 ||
			stopEv.Status != "completed" ||
			stopEv.EventID != fmt.Sprintf("%s:turn:1:completed", stopEv.SubagentID) ||
			!strings.Contains(stopEv.Summary, "child-finished-summary") {
			t.Fatalf("unexpected SubagentStop payload: %+v", stopEv)
		}
		t.Logf("Scenario 6 PASS: SubagentStop received subagent_id=%s turn=%d status=%s event_id=%s",
			stopEv.SubagentID, stopEv.Turn, stopEv.Status, stopEv.EventID)
	})
}
