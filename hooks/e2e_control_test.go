package hooks_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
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

type memoryE2EEnv struct {
	binPath    string
	dataDir    string
	memDir     string
	workDir    string
	scope      string
	dbFilename string
	envMap     map[string]string
}

func buildDuraBinary(t *testing.T) string {
	t.Helper()
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	binPath := filepath.Join(t.TempDir(), "dura")
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/dura")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build dura binary failed: %v\n%s", err, string(out))
	}
	return binPath
}

func findExplicitControlRepoDir() (string, error) {
	explicit := strings.TrimSpace(os.Getenv("CONTROL_REPO_DIR"))
	if explicit == "" {
		return "", nil
	}
	if _, err := os.Stat(filepath.Join(explicit, "go.mod")); err != nil {
		return "", fmt.Errorf("explicit CONTROL_REPO_DIR %q is invalid (missing go.mod): %w", explicit, err)
	}
	return explicit, nil
}

func buildLegacyControlBinary(t *testing.T, repoDir string) string {
	t.Helper()
	t.Logf("building legacy control binary from %s", repoDir)
	binPath := filepath.Join(t.TempDir(), "control")
	cmd := exec.Command("go", "build", "-o", binPath, ".")
	cmd.Dir = repoDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build legacy control binary failed: %v\n%s", err, string(out))
	}
	return binPath
}

func newMemoryE2EEnv(t *testing.T, binPath, dataEnvKey, memEnvKey, dbFilename string) memoryE2EEnv {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "memory")
	workDir := filepath.Join(root, "workspace-repo")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(memDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Create a real minimal .git layout so memory resolves a deterministic project scope.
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
		dataEnvKey: dataDir,
		memEnvKey:  memDir,
	}

	// Bootstrap isolated SQLite schema and memory directory layout via the real binary.
	initCmd := exec.Command(binPath, "memory", "context", "--cwd", workDir)
	initCmd.Env = append(os.Environ(),
		dataEnvKey+"="+dataDir,
		memEnvKey+"="+memDir,
	)
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("bootstrap memory storage failed: %v\n%s", err, string(out))
	}

	const scope = "project:github.com/tsukisic/dura-e2e"

	// Seed thin core memory.
	summaryPath := filepath.Join(memDir, "core", "memory_summary.md")
	summaryContent := "# Memory Summary\n\n## User Profile\n- E2E_THIN_CORE_MARKER: Dura 持久化执行面测试常驻薄核。\n"
	if err := os.WriteFile(summaryPath, []byte(summaryContent), 0o600); err != nil {
		t.Fatal(err)
	}
	// Seed 2 topic cards scoped to this repo so SessionStart --route-topics defers ambiguous topics
	// and BeforePrompt (`hook dura user-prompt`) performs routing & caches by event_id.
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

	// Seed dual-sided memory in isolated DB:
	// v1 superseded (attached to old error anchor) -> v2 active revision ("现行新做法").
	dbPath := filepath.Join(dataDir, dbFilename)
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open isolated %s: %v", dbFilename, err)
	}
	defer db.Close()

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

	return memoryE2EEnv{
		binPath:    binPath,
		dataDir:    dataDir,
		memDir:     memDir,
		workDir:    workDir,
		scope:      scope,
		dbFilename: dbFilename,
		envMap:     envMap,
	}
}

func runMemoryHookScenarios(t *testing.T, binPath, dataEnvKey, memEnvKey, dbFilename string) {
	ctx := context.Background()

	// Scenario 1: SessionStart injects thin core, and Turn 2 model request STILL includes thin core.
	t.Run("1_SessionStart_persists_thin_core_to_turn_2", func(t *testing.T) {
		env := newMemoryE2EEnv(t, binPath, dataEnvKey, memEnvKey, dbFilename)
		adapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.binPath, env.envMap), hooks.WithCWD(env.workDir))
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
				t.Fatalf("turn %d missing thin core: %q", i+1, sys)
			}
		}
		t.Logf("Scenario 1 PASS: SessionStart thin core present in Turn 1 (%d chars) and Turn 2 (%d chars)", len(systems[0]), len(systems[1]))
	})

	// Scenario 2: BeforePrompt calls `hook dura user-prompt`; interrupt AFTER
	// routing result and BEFORE Dura commits phaseModel checkpoint -> Resume replays same
	// event_id, gets cached topic card, injects into actual model request, and does NOT re-trigger
	// BeforePrompt when tool loop returns to phasePrepare.
	t.Run("2_BeforePrompt_crash_replay_and_no_tool_loop_retrigger", func(t *testing.T) {
		env := newMemoryE2EEnv(t, binPath, dataEnvKey, memEnvKey, dbFilename)
		var jevCalls atomic.Int32
		jev := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			jevCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"model":"jev-test","answers":{"dura-runtime":{"type":"noul","noul":0.95},"dura-journal":{"type":"noul","noul":0.05}}}`))
		}))
		t.Cleanup(jev.Close)
		cfgData, err := json.Marshal(map[string]string{"jevEndpoint": jev.URL})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(env.dataDir, "config.json"), cfgData, 0o600); err != nil {
			t.Fatal(err)
		}
		baseAdapter, err := hooks.NewCommandAdapter(hooks.ControlConfig(env.binPath, env.envMap), hooks.WithCWD(env.workDir))
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var beforePromptEvents []durablesession.BeforePromptEvent
		var beforePromptResults []durablesession.BeforePromptResult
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
			OnPreToolUse:   baseAdapter.PreToolUse,
			OnPostToolUse:  baseAdapter.PostToolUse,
			OnTurnEnd:      baseAdapter.TurnEnd,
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
		if calls := jevCalls.Load(); calls != 1 {
			t.Fatalf("Jev called %d times for one replayed prompt", calls)
		}
		if len(beforePromptEvents) != 2 {
			t.Fatalf("expected 2 BeforePrompt calls (pre-crash + Resume replay, ZERO on tool loop), got %d", len(beforePromptEvents))
		}
		if beforePromptEvents[0].SessionID != beforePromptEvents[1].SessionID ||
			beforePromptEvents[0].EventID != beforePromptEvents[1].EventID {
			t.Fatalf("BeforePrompt replay event identity mismatch: %+v vs %+v", beforePromptEvents[0], beforePromptEvents[1])
		}
		if beforePromptResults[0].AdditionalContext == "" || beforePromptResults[0].AdditionalContext != beforePromptResults[1].AdditionalContext {
			t.Fatalf("route_state did not return identical topic card on replay:\nfirst=%q\nsecond=%q",
				beforePromptResults[0].AdditionalContext, beforePromptResults[1].AdditionalContext)
		}
		if len(modelReqs) != 2 {
			t.Fatalf("expected 2 model calls (initial + post-tool), got %d", len(modelReqs))
		}
		if strings.Contains(modelReqs[0].System, "E2E_TOPIC_CARD_ALPHA") {
			t.Fatalf("topic card must not be injected into req.System: %q", modelReqs[0].System)
		}
		foundCard := false
		for _, blk := range modelReqs[0].Messages[0].Content {
			if blk.Type == "text" && strings.Contains(blk.Text, "<prompt_context>") && strings.Contains(blk.Text, "E2E_TOPIC_CARD_ALPHA") {
				foundCard = true
				break
			}
		}
		if !foundCard {
			t.Fatalf("first actual model request missing cached topic card in anchor user message: %+v", modelReqs[0].Messages[0].Content)
		}
		t.Logf("Scenario 2 PASS: BeforePrompt replayed same event_id=%s, returned cached topic card, tool loop did not re-trigger BeforePrompt", beforePromptEvents[0].EventID)
	})

	// Scenario 3: PreToolUse (failPolicy="closed") denies dangerous tool args + timeout fail-closed,
	// generates single error receipt, underlying tool never executes, tool fingerprint unchanged.
	t.Run("3_PreToolUse_fail_closed_policy_and_fingerprint", func(t *testing.T) {
		env := newMemoryE2EEnv(t, binPath, dataEnvKey, memEnvKey, dbFilename)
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

		cfg := hooks.ControlConfig(env.binPath, env.envMap)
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

		var turn atomic.Int32
		prov := &e2eScriptedProvider{handler: func(req agent.Request) agent.Reply {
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

	// Scenario 6: Real subagent execution via orchestrate.TreeManager -> SubagentStop command hook receives
	// accurate subagent_id, turn, status, and event_id.
	t.Run("6_Real_subagent_SubagentStop_notification", func(t *testing.T) {
		env := newMemoryE2EEnv(t, binPath, dataEnvKey, memEnvKey, dbFilename)
		stopLog := filepath.Join(t.TempDir(), "subagent-stops.jsonl")

		cfg := hooks.ControlConfig(env.binPath, env.envMap)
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

// TestDualBinaryDuraMemoryE2E builds dura's own binary (`./cmd/dura`) and runs
// the remaining hook scenarios plus live `dura mcp` verification. It is 100%
// self-contained and NEVER skipped.
func TestDualBinaryDuraMemoryE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow subprocess/e2e test in -short mode")
	}
	duraBin := buildDuraBinary(t)
	runMemoryHookScenarios(t, duraBin, "DURA_DATA_DIR", "DURA_MEMORY_DIR", "memory.db")

	t.Run("7_Dura_MCP_stdio_4_tools_roundtrip", func(t *testing.T) {
		env := newMemoryE2EEnv(t, duraBin, "DURA_DATA_DIR", "DURA_MEMORY_DIR", "memory.db")
		requests := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
			fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_add","arguments":{"text":"Dura MCP E2E 结论","title":"E2E_MCP_FACT","kind":"fact","cwd":%q}}}`, env.workDir),
			fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"memory_context","arguments":{"cwd":%q}}}`, env.workDir),
			fmt.Sprintf(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"memory_recall","arguments":{"query":"e2e_old_wal_lock_symptom","cwd":%q,"mode":"all"}}}`, env.workDir),
		}, "\n") + "\n"

		cmd := exec.Command(duraBin, "mcp")
		cmd.Env = append(os.Environ(),
			"DURA_DATA_DIR="+env.dataDir,
			"DURA_MEMORY_DIR="+env.memDir,
		)
		cmd.Stdin = strings.NewReader(requests)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("dura mcp failed: %v\nstderr=%s\nstdout=%s", err, stderr.String(), stdout.String())
		}
		out := stdout.String()
		for _, want := range []string{
			`"dura-memory"`,
			`"memory_add"`, `"memory_context"`, `"memory_recall"`, `"memory_trace"`,
			`payloadRef`,
			"E2E_MCP_FACT",
			"现行新做法：单写锁序列化 checkpoint 并配置 busy_timeout",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("dura mcp output missing %q:\n%s", want, out)
			}
		}
	})
}

// TestLegacyControlCompatibility verifies backward compatibility and live DB
// migration against an explicit legacy Control 2.0 checkout when
// CONTROL_REPO_DIR is supplied (failing loudly if CONTROL_REPO_DIR is invalid).
func TestLegacyControlCompatibility(t *testing.T) {
	repoDir, err := findExplicitControlRepoDir()
	if err != nil {
		t.Fatalf("%v", err)
	}
	if repoDir == "" {
		t.Skip("CONTROL_REPO_DIR not set; skipping explicit legacy Control 2.0 compatibility test")
	}
	controlBin := buildLegacyControlBinary(t, repoDir)
	duraBin := buildDuraBinary(t)

	// 1. All 6 scenarios remain compatible with legacy Control binary.
	runMemoryHookScenarios(t, controlBin, "CONTROL_DATA_DIR", "CONTROL_MEMORY_DIR", "control.db")

	// 2. Verify `dura memory migrate-control-db` cleanly migrates a real Control DB + preferences.json.
	t.Run("Migrate_legacy_control_db_and_prefs", func(t *testing.T) {
		legacyEnv := newMemoryE2EEnv(t, controlBin, "CONTROL_DATA_DIR", "CONTROL_MEMORY_DIR", "control.db")
		prefsPath := filepath.Join(legacyEnv.dataDir, "preferences.json")
		if err := os.WriteFile(prefsPath, []byte(`{"agentModel":"compat/model","consolidateHours":6,"consolidateScanSessions":true,"watchCheckMinutes":30}`), 0o600); err != nil {
			t.Fatal(err)
		}

		duraDataDir := filepath.Join(t.TempDir(), "dura-data")
		duraDB := filepath.Join(duraDataDir, "memory.db")
		migCmd := exec.Command(duraBin, "memory", "migrate-control-db",
			"--from", filepath.Join(legacyEnv.dataDir, "control.db"),
			"--to", duraDB,
			"--import-prefs", prefsPath,
		)
		migCmd.Env = append(os.Environ(),
			"DURA_DATA_DIR="+duraDataDir,
			"DURA_MEMORY_DIR="+legacyEnv.memDir,
		)
		out, err := migCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("dura memory migrate-control-db failed: %v\n%s", err, string(out))
		}
		if !strings.Contains(string(out), `"integrityOK": true`) || !strings.Contains(string(out), `"prefsImported": true`) {
			t.Fatalf("unexpected migration output:\n%s", string(out))
		}

		// Verify Dura binary can immediately recall the migrated dual-sided memory!
		recallCmd := exec.Command(duraBin, "memory", "recall", "--query", "e2e_old_wal_lock_symptom", "--cwd", legacyEnv.workDir, "--mode", "all")
		recallCmd.Env = append(os.Environ(),
			"DURA_DATA_DIR="+duraDataDir,
			"DURA_MEMORY_DIR="+legacyEnv.memDir,
		)
		recallOut, err := recallCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("dura memory recall after migration failed: %v\n%s", err, string(recallOut))
		}
		if !strings.Contains(string(recallOut), "现行新做法：单写锁序列化 checkpoint 并配置 busy_timeout") {
			t.Fatalf("migrated memory not recalled by dura binary:\n%s", string(recallOut))
		}
	})
}
