package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/orchestrate"
)

type slashACPClient struct {
	t       *testing.T
	conn    net.Conn
	scanner *bufio.Scanner
	nextID  int
	notifs  []map[string]any
}

func dialSlashACPClient(t *testing.T, sockPath string) *slashACPClient {
	t.Helper()
	conn, err := net.DialTimeout("unix", sockPath, 3*time.Second)
	if err != nil {
		t.Fatalf("dial acp.sock %s: %v", sockPath, err)
	}
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &slashACPClient{t: t, conn: conn, scanner: sc}
}

func (c *slashACPClient) close() { _ = c.conn.Close() }

func (c *slashACPClient) call(method string, params any) (map[string]any, []map[string]any) {
	c.t.Helper()
	c.nextID++
	id := c.nextID
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		c.t.Fatalf("marshal RPC: %v", err)
	}
	if _, err := c.conn.Write(append(b, '\n')); err != nil {
		c.t.Fatalf("write RPC: %v", err)
	}
	var callNotifs []map[string]any
	for {
		if !c.scanner.Scan() {
			c.t.Fatalf("EOF waiting for response id=%d method=%s (err=%v)", id, method, c.scanner.Err())
		}
		var frame map[string]any
		if err := json.Unmarshal(c.scanner.Bytes(), &frame); err != nil {
			c.t.Fatalf("unmarshal frame: %v", err)
		}
		if rawID, ok := frame["id"]; ok && rawID != nil {
			if fID, ok := rawID.(float64); ok && int(fID) == id {
				return frame, callNotifs
			}
		}
		callNotifs = append(callNotifs, frame)
		c.notifs = append(c.notifs, frame)
	}
}

func (c *slashACPClient) readNextNotification() map[string]any {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	if !c.scanner.Scan() {
		c.t.Fatalf("EOF waiting for notification (err=%v)", c.scanner.Err())
	}
	var frame map[string]any
	if err := json.Unmarshal(c.scanner.Bytes(), &frame); err != nil {
		c.t.Fatalf("unmarshal notification: %v", err)
	}
	c.notifs = append(c.notifs, frame)
	return frame
}

func (c *slashACPClient) promptText(sessionID, text string) (map[string]any, string, []map[string]any) {
	c.t.Helper()
	resp, notifs := c.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": text}},
	})
	var chunks strings.Builder
	for _, n := range notifs {
		params, _ := n["params"].(map[string]any)
		upd, _ := params["update"].(map[string]any)
		if upd["sessionUpdate"] == "agent_message_chunk" {
			if content, ok := upd["content"].(map[string]any); ok {
				if txt, ok := content["text"].(string); ok {
					chunks.WriteString(txt)
				}
			}
		}
	}
	return resp, chunks.String(), notifs
}

type cwScriptedProvider struct {
	cw int
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p *cwScriptedProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	rep, err := p.fn(ctx, req)
	if err == nil && emit != nil {
		for _, b := range rep.Content {
			_ = emit(b)
		}
	}
	return rep, err
}

func (p *cwScriptedProvider) ModelContextWindow(string) int { return p.cw }

func startSlashTestDaemon(t *testing.T, prov agent.Provider, defaultMode string) (*daemon.Daemon, string) {
	t.Helper()
	root := shortTempDir(t)
	home := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{home, dataDir, memDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            home,
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: defaultMode,
		AutoRetry:          false,
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &noopSandboxRunner{}, nil
		},
	})
	d, err := daemon.Start(context.Background(), daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            home,
		DefaultCWD:         workDir,
		DefaultSandboxMode: defaultMode,
		Model:              "test-model",
		SessionFactory:     factory,
		DisableMemoryLoops: true,
		TickInterval:       50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, workDir
}

func TestACPSlashCommandsAdvertiseAndMode4DHotSwitch(t *testing.T) {
	var seenToolNames [][]string
	var mu sync.Mutex
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			names := make([]string, 0, len(req.Tools))
			for _, tl := range req.Tools {
				names = append(names, tl.Name)
			}
			mu.Lock()
			seenToolNames = append(seenToolNames, names)
			mu.Unlock()
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1})
	if resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}

	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	// Right after session/new response, server must push available_commands_update with all 7 commands.
	cmdNotif := c.readNextNotification()
	upd := cmdNotif["params"].(map[string]any)["update"].(map[string]any)
	if upd["sessionUpdate"] != "available_commands_update" {
		t.Fatalf("expected available_commands_update, got %v", upd)
	}
	rawCmds := upd["availableCommands"].([]any)
	var cmdNames []string
	for _, rc := range rawCmds {
		cmdNames = append(cmdNames, rc.(map[string]any)["name"].(string))
	}
	for _, want := range []string{"mode", "loop", "daemon", "btw", "context", "recall", "rewind"} {
		if !slices.Contains(cmdNames, want) {
			t.Fatalf("missing advertised command %q in %v", want, cmdNames)
		}
	}

	// 1. Bare /mode prints all 4 dimensions.
	modeResp, modeText, _ := c.promptText(sessionID, "/mode")
	if modeResp["error"] != nil || modeResp["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("bare /mode failed: %v", modeResp)
	}
	for _, tok := range []string{"mode=workspace-write", "backend=os", "net=off", "agents=on"} {
		if !strings.Contains(modeText, tok) {
			t.Fatalf("bare /mode = %q, missing %q", modeText, tok)
		}
	}

	// 2. 4D hot-switch: read-only + net=on + agents=off.
	swResp, swText, swNotifs := c.promptText(sessionID, "/mode read-only net=on agents=off")
	if swResp["error"] != nil || swResp["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("/mode switch failed: %v", swResp)
	}
	for _, tok := range []string{"mode=read-only", "backend=os", "net=on", "agents=off"} {
		if !strings.Contains(swText, tok) {
			t.Fatalf("switch /mode = %q, missing %q", swText, tok)
		}
	}
	var sawCurrentMode, sawConfigOpt bool
	for _, n := range swNotifs {
		u := n["params"].(map[string]any)["update"].(map[string]any)
		switch u["sessionUpdate"] {
		case "current_mode_update":
			if u["currentModeId"] == "read-only" {
				sawCurrentMode = true
			}
		case "config_option_update":
			sawConfigOpt = true
		}
	}
	if !sawCurrentMode || !sawConfigOpt {
		t.Fatalf("expected current_mode_update and config_option_update, got mode=%v cfg=%v", sawCurrentMode, sawConfigOpt)
	}

	// Verify persisted active_policy_json in daemon.db.
	run, ok, err := d.Store().GetSupervisedRun(context.Background(), sessionID)
	if err != nil || !ok {
		t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
	}
	if run.ActiveExecMode != "read-only" || run.PendingExecMode != "" {
		t.Fatalf("persisted exec modes: active=%q pending=%q", run.ActiveExecMode, run.PendingExecMode)
	}
	persistedPol, err := policy.UnmarshalSnapshot(run.ActivePolicyJSON)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot(%q): %v", run.ActivePolicyJSON, err)
	}
	if persistedPol.SandboxMode != policy.SandboxReadOnly || !persistedPol.NetworkAccess || persistedPol.AgentsEnabled {
		t.Fatalf("persisted policy = %+v, want read-only net=true agents=false", persistedPol)
	}

	// Verify agents=off actually removed spawn_agent from the next model turn's tool catalog.
	pResp, _, _ := c.promptText(sessionID, "ping")
	if pResp["error"] != nil {
		t.Fatalf("ping prompt failed: %v", pResp["error"])
	}
	mu.Lock()
	lastTools := seenToolNames[len(seenToolNames)-1]
	mu.Unlock()
	if slices.Contains(lastTools, "spawn_agent") {
		t.Fatalf("expected spawn_agent removed when agents=off, got tools %v", lastTools)
	}

	// 3. Invalid/retired mode token returns RPC error without mutating policy.
	errResp, _, _ := c.promptText(sessionID, "/mode host")
	if errResp["error"] == nil {
		t.Fatalf("expected RPC error for retired /mode host, got %v", errResp)
	}
}

func TestACPSlashCommandsLoopAndDaemonApprove(t *testing.T) {
	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification() // available_commands_update

	// 1. /loop add -> list -> /daemon jobs -> delete -> list
	addResp, addText, _ := c.promptText(sessionID, "/loop @every 10m run nightly health check")
	if addResp["error"] != nil {
		t.Fatalf("/loop add failed: %v", addResp["error"])
	}
	if !strings.Contains(addText, "job-") || !strings.Contains(addText, "@every 10m") || !strings.Contains(addText, "nextRunAt:") {
		t.Fatalf("unexpected /loop add text:\n%s", addText)
	}
	jobs, err := d.Store().ListScheduledJobs(context.Background())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ListScheduledJobs: len=%d err=%v", len(jobs), err)
	}
	jobID := jobs[0].ID
	if jobs[0].CWD != workDir || jobs[0].ExecMode != "workspace-write" || jobs[0].Model != "test-model" {
		t.Fatalf("job did not inherit session settings: %+v", jobs[0])
	}

	_, listText, _ := c.promptText(sessionID, "/loop list")
	if !strings.Contains(listText, jobID) || !strings.Contains(listText, "run nightly health check") {
		t.Fatalf("/loop list missing job: %s", listText)
	}
	_, dJobsText, _ := c.promptText(sessionID, "/daemon jobs")
	if !strings.Contains(dJobsText, jobID) {
		t.Fatalf("/daemon jobs missing job: %s", dJobsText)
	}

	// 2. Seed two needs_attention supervised runs and test /daemon status + /daemon approve retry & resume.
	retryDB := filepath.Join(workDir, "retry-run.sqlite")
	if err := d.Store().UpsertSupervisedRun(context.Background(), daemon.SupervisedRun{
		SessionID: "sess-needs-retry",
		SessionDB: retryDB,
		CWD:       workDir,
		Source:    "acp",
		State:     daemon.RunStateActive,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Store().TransitionNeedsAttention(context.Background(), "sess-needs-retry", "auth_or_config_error", "HTTP 401"); err != nil {
		t.Fatal(err)
	}

	frozenJDir := filepath.Join(workDir, "frozen-journal")
	if err := os.MkdirAll(frozenJDir, 0o700); err != nil {
		t.Fatal(err)
	}
	frozenMarker := filepath.Join(frozenJDir, "frozen")
	if err := os.WriteFile(frozenMarker, []byte("checksum mismatch"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.Store().UpsertSupervisedRun(context.Background(), daemon.SupervisedRun{
		SessionID:  "sess-frozen",
		SessionDB:  filepath.Join(workDir, "frozen-run.sqlite"),
		JournalDir: frozenJDir,
		CWD:        workDir,
		Source:     "acp",
		State:      daemon.RunStateActive,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Store().TransitionNeedsAttention(context.Background(), "sess-frozen", "journal_frozen", "checksum mismatch"); err != nil {
		t.Fatal(err)
	}

	stResp, stText, _ := c.promptText(sessionID, "/daemon")
	if stResp["error"] != nil {
		t.Fatalf("/daemon failed: %v", stResp["error"])
	}
	for _, want := range []string{"scheduledJobs=1", "sess-needs-retry", "auth_or_config_error", "incidentSeq=1", "sess-frozen", "journal_frozen"} {
		if !strings.Contains(stText, want) {
			t.Fatalf("/daemon status missing %q:\n%s", want, stText)
		}
	}

	// Default approve action = retry.
	ap1Resp, ap1Text, _ := c.promptText(sessionID, "/daemon approve sess-needs-retry")
	if ap1Resp["error"] != nil || !strings.Contains(ap1Text, "action=retry") {
		t.Fatalf("/daemon approve retry failed: resp=%v text=%q", ap1Resp, ap1Text)
	}
	updatedRetry, _, err := d.Store().GetSupervisedRun(context.Background(), "sess-needs-retry")
	if err != nil || updatedRetry.State != daemon.RunStateBackoff {
		t.Fatalf("after approve retry: state=%q err=%v", updatedRetry.State, err)
	}

	// Approve frozen run with resume -> unfreezes marker and transitions to active.
	ap2Resp, ap2Text, _ := c.promptText(sessionID, "/daemon approve sess-frozen resume")
	if ap2Resp["error"] != nil || !strings.Contains(ap2Text, "action=unfreeze") {
		t.Fatalf("/daemon approve resume failed: resp=%v text=%q", ap2Resp, ap2Text)
	}
	if _, statErr := os.Stat(frozenMarker); !os.IsNotExist(statErr) {
		t.Fatalf("expected frozen marker removed, statErr=%v", statErr)
	}

	// Delete the scheduled job.
	delResp, delText, _ := c.promptText(sessionID, "/loop delete "+jobID)
	if delResp["error"] != nil || !strings.Contains(delText, jobID) {
		t.Fatalf("/loop delete failed: resp=%v text=%q", delResp, delText)
	}
	_, emptyList, _ := c.promptText(sessionID, "/loop list")
	if !strings.Contains(emptyList, "No scheduled jobs") {
		t.Fatalf("expected empty jobs list, got %q", emptyList)
	}
}

func TestACPSlashCommandsBtwAndContext(t *testing.T) {
	var (
		mu       sync.Mutex
		requests []agent.Request
		calls    atomic.Int32
	)
	prov := &cwScriptedProvider{
		cw: 100000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			calls.Add(1)
			mu.Lock()
			requests = append(requests, req)
			mu.Unlock()
			if strings.Contains(req.System, "/btw") {
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "side-answer: port 8080"}}, StopReason: "stop"}, nil
			}
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "main-answer"}}, StopReason: "stop"}, nil
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	// Normal turn to seed transcript.
	resp, _, _ := c.promptText(sessionID, "Remember we use port 8080")
	if resp["error"] != nil {
		t.Fatalf("seed turn failed: %v", resp["error"])
	}
	run, _, err := d.Store().GetSupervisedRun(context.Background(), sessionID)
	if err != nil {
		t.Fatal(err)
	}
	entriesBefore, err := durablesession.ReadTranscript(context.Background(), run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}

	// /context makes ZERO LLM calls!
	callsBeforeCtx := calls.Load()
	ctxResp, ctxText, _ := c.promptText(sessionID, "/context")
	if ctxResp["error"] != nil {
		t.Fatalf("/context failed: %v", ctxResp["error"])
	}
	if calls.Load() != callsBeforeCtx {
		t.Fatalf("/context must make zero LLM calls, made %d", calls.Load()-callsBeforeCtx)
	}
	for _, want := range []string{sessionID, workDir, "test-model", "mode=workspace-write", "activeMessages=2", "branch=", "builtins=", "eager_mcp=", "deferred_mcp=", "/ 100000 tokens"} {
		if !strings.Contains(ctxText, want) {
			t.Fatalf("/context missing %q:\n%s", want, ctxText)
		}
	}

	// /btw calls Provider.Stream ONCE with zero tools and does NOT mutate SQLite transcript!
	btwResp, btwText, _ := c.promptText(sessionID, "/btw which port did I mention?")
	if btwResp["error"] != nil || btwResp["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("/btw failed: %v", btwResp)
	}
	if btwText != "side-answer: port 8080" {
		t.Fatalf("/btw text = %q, want %q", btwText, "side-answer: port 8080")
	}
	mu.Lock()
	btwReq := requests[len(requests)-1]
	mu.Unlock()
	if len(btwReq.Tools) != 0 {
		t.Fatalf("/btw must expose zero tools, got %d", len(btwReq.Tools))
	}
	if len(btwReq.Messages) < 3 || !strings.Contains(btwReq.Messages[0].Content[0].Text, "port 8080") {
		t.Fatalf("/btw did not include recent conversation snapshot: %+v", btwReq.Messages)
	}

	entriesAfter, err := durablesession.ReadTranscript(context.Background(), run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	if len(entriesAfter) != len(entriesBefore) {
		t.Fatalf("/btw mutated SQLite transcript: before=%d after=%d", len(entriesBefore), len(entriesAfter))
	}
}

func TestACPSlashCommandsRecallMinimalPrivilegeBoundsAndInjection(t *testing.T) {
	var (
		mu             sync.Mutex
		recallStep     int
		forceLoopMode  bool
		observedTools  [][]string
		mainPromptReqs []agent.Request
	)

	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			if strings.Contains(req.System, "read-only memory recall assistant") {
				mu.Lock()
				step := recallStep
				recallStep++
				forceLoop := forceLoopMode
				var names []string
				for _, tl := range req.Tools {
					names = append(names, tl.Name)
				}
				observedTools = append(observedTools, names)
				mu.Unlock()

				if forceLoop {
					// Always try to call memory_recall until final step removes tools.
					if len(req.Tools) > 0 {
						return agent.Reply{
							Content: []agent.Block{{
								Type:      "tool_call",
								ID:        "tc-loop",
								Name:      "memory_recall",
								Arguments: json.RawMessage(`{"query":"gateway"}`),
							}},
							StopReason: "tool_use",
						}, nil
					}
					return agent.Reply{
						Content:    []agent.Block{{Type: "text", Text: "forced final synthesis"}},
						StopReason: "stop",
					}, nil
				}

				switch step {
				case 0:
					return agent.Reply{
						Content: []agent.Block{{
							Type:      "tool_call",
							ID:        "tc-1",
							Name:      "memory_recall",
							Arguments: json.RawMessage(`{"query":"gateway port"}`),
						}},
						StopReason: "tool_use",
					}, nil
				case 1:
					// Confirm tool result from memory_recall contained our seeded memory!
					last := req.Messages[len(req.Messages)-1]
					if last.Role != "tool" || !strings.Contains(last.Content[0].Text, "8080") {
						return agent.Reply{Content: []agent.Block{{Type: "text", Text: "MISSING_SEEDED_MEMORY:" + last.Content[0].Text}}, StopReason: "stop"}, nil
					}
					// Produce an oversized multi-byte UTF-8 summary (> 4000 bytes) to verify UTF-8 safe byte cap!
					huge := "核心结论：本机测试网关固定监听 8080 端口。\n" + strings.Repeat("中文记忆详情填充块。", 300)
					return agent.Reply{
						Content:    []agent.Block{{Type: "text", Text: huge}},
						StopReason: "stop",
					}, nil
				default:
					return agent.Reply{Content: []agent.Block{{Type: "text", Text: "done"}}, StopReason: "stop"}, nil
				}
			}

			mu.Lock()
			mainPromptReqs = append(mainPromptReqs, req)
			mu.Unlock()
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "main-ok"}}, StopReason: "stop"}, nil
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	// Seed a real memory in the isolated daemon MemoryEngine.
	if _, err := d.MemoryEngine().AddMemory(context.Background(), memory.MemoryAddInput{
		Text:   "Local test gateway port is fixed at 8080 (本机测试网关固定监听 8080 端口，禁止改端口).",
		Title:  "gateway port 8080 convention",
		Kind:   "decision",
		Scope:  "global",
		Cwd:    workDir,
		Source: "cli",
	}); err != nil {
		t.Fatalf("AddMemory: %v", err)
	}

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	// 1. Run /recall gateway port.
	recResp, recText, _ := c.promptText(sessionID, "/recall gateway port")
	if recResp["error"] != nil {
		t.Fatalf("/recall failed: %v", recResp["error"])
	}
	if !strings.HasPrefix(recText, "<dura-memory>\n") || !strings.HasSuffix(recText, "\n</dura-memory>") {
		t.Fatalf("/recall output must be wrapped in <dura-memory>, got:\n%s", recText)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(recText, "<dura-memory>\n"), "\n</dura-memory>")
	if len(body) > 4000 {
		t.Fatalf("/recall body exceeded 4000 bytes: got %d", len(body))
	}
	if !utf8.ValidString(body) {
		t.Fatal("/recall truncated summary produced invalid UTF-8")
	}
	if !strings.Contains(body, "8080") {
		t.Fatalf("/recall body missing recalled memory fact: %q", body)
	}

	// Verify ONLY the 3 read-only memory tools were exposed!
	mu.Lock()
	for i, toolList := range observedTools {
		sorted := slices.Clone(toolList)
		slices.Sort(sorted)
		want := []string{"memory_context", "memory_recall", "memory_trace"}
		if !slices.Equal(sorted, want) {
			t.Fatalf("recall step %d exposed tools %v, want strictly %v", i, sorted, want)
		}
	}
	mu.Unlock()

	// Verify injected context appears in the NEXT normal prompt!
	nextResp, _, _ := c.promptText(sessionID, "now use that port")
	if nextResp["error"] != nil {
		t.Fatalf("next prompt after /recall failed: %v", nextResp["error"])
	}
	mu.Lock()
	if len(mainPromptReqs) != 1 {
		t.Fatalf("expected 1 main prompt request, got %d", len(mainPromptReqs))
	}
	msgs := mainPromptReqs[0].Messages
	mu.Unlock()
	if len(msgs) != 3 || msgs[0].Role != "user" || msgs[0].Content[0].Text != "/recall gateway port" ||
		msgs[1].Role != "assistant" || !strings.HasPrefix(msgs[1].Content[0].Text, "<dura-memory>\n") ||
		msgs[2].Role != "user" || msgs[2].Content[0].Text != "now use that port" {
		t.Fatalf("unexpected injected messages on next turn: %+v", msgs)
	}

	// 2. Verify maxRecallSteps=5 bound forces final synthesis with zero tools on step 5.
	mu.Lock()
	recallStep = 0
	forceLoopMode = true
	observedTools = nil
	mu.Unlock()

	boundResp, boundText, _ := c.promptText(sessionID, "/recall loop-bound-test")
	if boundResp["error"] != nil {
		t.Fatalf("bounded /recall failed: %v", boundResp["error"])
	}
	if !strings.Contains(boundText, "forced final synthesis") {
		t.Fatalf("expected forced final synthesis text, got %q", boundText)
	}
	mu.Lock()
	gotSteps := recallStep
	lastStepTools := observedTools[len(observedTools)-1]
	mu.Unlock()
	if gotSteps != 5 {
		t.Fatalf("expected exactly 5 recall steps, got %d", gotSteps)
	}
	if len(lastStepTools) != 0 {
		t.Fatalf("final recall step must pass zero tools to force synthesis, got %v", lastStepTools)
	}
}

func TestACPSlashCommandsRewindNonDestructiveProjectionTree(t *testing.T) {
	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			last := req.Messages[len(req.Messages)-1].Content[0].Text
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "reply:" + last}}, StopReason: "stop"}, nil
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	keepFile := filepath.Join(workDir, "keep.txt")
	if err := os.WriteFile(keepFile, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	for _, prompt := range []string{"turn-1", "turn-2", "turn-3"} {
		r, _, _ := c.promptText(sessionID, prompt)
		if r["error"] != nil {
			t.Fatalf("prompt %q failed: %v", prompt, r["error"])
		}
	}

	run, _, err := d.Store().GetSupervisedRun(context.Background(), sessionID)
	if err != nil {
		t.Fatal(err)
	}
	snap3, err := durablesession.ReadTranscriptSnapshot(context.Background(), run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	head3 := snap3.HeadEntryID

	// 1. /rewind list
	listResp, listText, _ := c.promptText(sessionID, "/rewind list")
	if listResp["error"] != nil {
		t.Fatalf("/rewind list failed: %v", listResp["error"])
	}
	for _, want := range []string{"1.", "turn-3", "2.", "turn-2", "3.", "turn-1"} {
		if !strings.Contains(listText, want) {
			t.Fatalf("/rewind list missing %q:\n%s", want, listText)
		}
	}

	// 2. Default /rewind (1 turn) -> leaves 2 user turns (4 messages).
	rw1Resp, rw1Text, _ := c.promptText(sessionID, "/rewind")
	if rw1Resp["error"] != nil || !strings.Contains(rw1Text, "Rewound 1 user turn") || !strings.Contains(rw1Text, "/rewind "+head3) {
		t.Fatalf("/rewind default failed: resp=%v text=%q", rw1Resp, rw1Text)
	}
	_, ctxAfter1, _ := c.promptText(sessionID, "/context")
	if !strings.Contains(ctxAfter1, "activeMessages=4") {
		t.Fatalf("expected 4 active messages after 1-turn rewind:\n%s", ctxAfter1)
	}

	// 3. /rewind 2 -> rewinds remaining 2 turns to root (0 active messages).
	rw2Resp, _, _ := c.promptText(sessionID, "/rewind 2")
	if rw2Resp["error"] != nil {
		t.Fatalf("/rewind 2 failed: %v", rw2Resp["error"])
	}
	_, ctxAtRoot, _ := c.promptText(sessionID, "/context")
	if !strings.Contains(ctxAtRoot, "activeMessages=0") {
		t.Fatalf("expected 0 active messages at root:\n%s", ctxAtRoot)
	}

	// 4. Jump back to head3 via <entry_id> prefix -> restores all 6 active messages!
	jumpResp, jumpText, _ := c.promptText(sessionID, "/rewind "+head3[:8])
	if jumpResp["error"] != nil || !strings.Contains(jumpText, head3) {
		t.Fatalf("/rewind <entry_id> jump back failed: resp=%v text=%q", jumpResp, jumpText)
	}
	_, ctxRestored, _ := c.promptText(sessionID, "/context")
	if !strings.Contains(ctxRestored, "activeMessages=6") {
		t.Fatalf("expected 6 active messages after jump back:\n%s", ctxRestored)
	}

	// 5. Rewind past turn 1 (/rewind 99) -> root, while preserving SQLite entries and workspace files!
	rwPastResp, rwPastText, _ := c.promptText(sessionID, "/rewind 99")
	if rwPastResp["error"] != nil || !strings.Contains(rwPastText, "Rewound 3 user turns to root") {
		t.Fatalf("/rewind 99 failed: resp=%v text=%q", rwPastResp, rwPastText)
	}
	_, ctxRoot2, _ := c.promptText(sessionID, "/context")
	if !strings.Contains(ctxRoot2, "activeMessages=0") {
		t.Fatalf("expected 0 active messages after /rewind 99:\n%s", ctxRoot2)
	}
	data, err := os.ReadFile(keepFile)
	if err != nil || string(data) != "untouched" {
		t.Fatalf("workspace file must remain untouched by projection-tree rewind: %q, err=%v", string(data), err)
	}
}

func TestACPSlashCommandsConcurrentModeAndPendingReconcile(t *testing.T) {
	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")

	cA := dialSlashACPClient(t, d.ACPSocketPath())
	defer cA.close()
	cB := dialSlashACPClient(t, d.ACPSocketPath())
	defer cB.close()

	_, _ = cA.call("initialize", map[string]any{"protocolVersion": 1})
	_, _ = cB.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := cA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = cA.readNextNotification()

	loadResp, _ := cB.call("session/load", map[string]any{"sessionId": sessionID, "cwd": workDir, "mcpServers": []any{}})
	if loadResp["error"] != nil {
		t.Fatalf("cB session/load: %v", loadResp["error"])
	}
	_ = cB.readNextNotification()

	// Concurrent 4D /mode patches on disjoint dimensions must BOTH survive (no lost update).
	var wg sync.WaitGroup
	var errA, errB any
	wg.Add(2)
	go func() {
		defer wg.Done()
		r, _, _ := cA.promptText(sessionID, "/mode net=on")
		errA = r["error"]
	}()
	go func() {
		defer wg.Done()
		r, _, _ := cB.promptText(sessionID, "/mode agents=off")
		errB = r["error"]
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("concurrent /mode patches failed: errA=%v errB=%v", errA, errB)
	}

	_, modeText, _ := cA.promptText(sessionID, "/mode")
	if !strings.Contains(modeText, "net=on") || !strings.Contains(modeText, "agents=off") {
		t.Fatalf("lost update after concurrent /mode patches: %q", modeText)
	}

	// Close both clients so session is closed in registry (state=idle), then
	// inject an unreconciled pending_* policy switch to simulate a crash mid-switch.
	_, _ = cA.call("session/close", map[string]any{"sessionId": sessionID})
	_, _ = cB.call("session/close", map[string]any{"sessionId": sessionID})

	pendingSnap, err := (policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxReadOnly,
		SandboxBackend: policy.BackendOS,
		NetworkAccess:  false,
		AgentsEnabled:  false,
	}).MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := d.Store().BeginModeSwitchPendingWithPolicy(ctx, sessionID, "read-only", "", "", pendingSnap); err != nil {
		t.Fatalf("BeginModeSwitchPendingWithPolicy: %v", err)
	}

	// 1. Supervisor ReconcileSupervisedRuns must pick up and reconcile pending_* even on an idle run.
	d.ReconcileSupervisedRuns(ctx)
	runAfterSup, ok, err := d.Store().GetSupervisedRun(ctx, sessionID)
	if err != nil || !ok {
		t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
	}
	if runAfterSup.PendingExecMode != "" || runAfterSup.PendingPolicyJSON != "" {
		t.Fatalf("supervisor failed to reconcile pending_* on idle run: %+v", runAfterSup)
	}
	if runAfterSup.State != daemon.RunStateIdle {
		t.Fatalf("idle run state mutated by pending reconcile: %q", runAfterSup.State)
	}

	// 2. Re-inject pending_* and immediately open via session/load: OpenSession must reconcile pending_*.
	if err := d.Store().BeginModeSwitchPendingWithPolicy(ctx, sessionID, "read-only", "", "", pendingSnap); err != nil {
		t.Fatal(err)
	}
	reopenResp, _ := cA.call("session/load", map[string]any{"sessionId": sessionID, "cwd": workDir, "mcpServers": []any{}})
	if reopenResp["error"] != nil {
		t.Fatalf("session/load with pending_* failed: %v", reopenResp["error"])
	}
	_ = cA.readNextNotification()
	runAfterOpen, _, err := d.Store().GetSupervisedRun(ctx, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if runAfterOpen.PendingExecMode != "" || runAfterOpen.PendingPolicyJSON != "" {
		t.Fatalf("OpenSession left unreconciled pending_*: %+v", runAfterOpen)
	}
}

func TestACPSlashCommandsLoopPolicyInheritanceOnExecution(t *testing.T) {
	var (
		mu             sync.Mutex
		queueToolNames []string
		queueRan       atomic.Bool
	)
	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			if len(req.Messages) > 0 && strings.Contains(req.Messages[0].Content[0].Text, "scheduled policy audit") {
				names := make([]string, 0, len(req.Tools))
				for _, tl := range req.Tools {
					names = append(names, tl.Name)
				}
				mu.Lock()
				queueToolNames = names
				mu.Unlock()
				queueRan.Store(true)
			}
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "audit-ok"}}, StopReason: "stop"}, nil
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	// Switch session to read-only + net=on + agents=off, then schedule a /loop job.
	swResp, _, _ := c.promptText(sessionID, "/mode read-only net=on agents=off")
	if swResp["error"] != nil {
		t.Fatalf("/mode switch: %v", swResp["error"])
	}
	addResp, _, _ := c.promptText(sessionID, "/loop @every 1h scheduled policy audit")
	if addResp["error"] != nil {
		t.Fatalf("/loop add: %v", addResp["error"])
	}

	ctx := context.Background()
	jobs, err := d.Store().ListScheduledJobs(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("ListScheduledJobs: len=%d err=%v", len(jobs), err)
	}
	if jobs[0].PolicyJSON == "" {
		t.Fatalf("expected scheduled job to persist full 4D PolicyJSON, got %+v", jobs[0])
	}

	// Force job due immediately so scheduler dequeues & executes it end-to-end.
	dueJob := jobs[0]
	dueJob.NextRunAt = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	if _, err := d.Store().AddScheduledJob(ctx, dueJob); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "scheduled job executed", func() bool {
		if !queueRan.Load() {
			return false
		}
		evs, err := d.Store().ListQueueEvents(ctx, daemon.QueueStatusCompleted)
		return err == nil && len(evs) == 1
	})

	mu.Lock()
	gotTools := slices.Clone(queueToolNames)
	mu.Unlock()
	if slices.Contains(gotTools, "spawn_agent") {
		t.Fatalf("scheduled job re-enabled agents=on despite session agents=off: tools=%v", gotTools)
	}
	if slices.Contains(gotTools, "write") || slices.Contains(gotTools, "edit") {
		t.Fatalf("scheduled job lost read-only mode: tools=%v", gotTools)
	}

	evs, err := d.Store().ListQueueEvents(ctx, daemon.QueueStatusCompleted)
	if err != nil || len(evs) != 1 {
		t.Fatalf("ListQueueEvents: %+v err=%v", evs, err)
	}
	qRun, ok, err := d.Store().GetSupervisedRun(ctx, evs[0].SessionID)
	if err != nil || !ok {
		t.Fatalf("GetSupervisedRun(%s): ok=%v err=%v", evs[0].SessionID, ok, err)
	}
	qPol, err := policy.UnmarshalSnapshot(qRun.ActivePolicyJSON)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot(%q): %v", qRun.ActivePolicyJSON, err)
	}
	if qPol.SandboxMode != policy.SandboxReadOnly || !qPol.NetworkAccess || qPol.AgentsEnabled {
		t.Fatalf("queued run lost 4D policy dimensions: %+v", qPol)
	}
}

func TestACPSlashCommandsDaemonApproveGuardsAndChildJournalUnfreeze(t *testing.T) {
	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	_, _ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	ctx := context.Background()
	// 1. Approving a non-needs_attention run (idle/completed/active) must be rejected without mutating state.
	if err := d.Store().UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID: "sess-completed",
		SessionDB: filepath.Join(workDir, "completed.sqlite"),
		CWD:       workDir,
		Source:    "acp",
		State:     daemon.RunStateCompleted,
		LastError: "keep-me",
	}); err != nil {
		t.Fatal(err)
	}
	badResp, _, _ := c.promptText(sessionID, "/daemon approve sess-completed retry")
	if badResp["error"] == nil {
		t.Fatalf("expected /daemon approve on completed run to be rejected, got %v", badResp)
	}
	stillCompleted, _, _ := d.Store().GetSupervisedRun(ctx, "sess-completed")
	if stillCompleted.State != daemon.RunStateCompleted || stillCompleted.LastError != "keep-me" {
		t.Fatalf("rejected approve mutated non-needs_attention run: %+v", stillCompleted)
	}

	// 2. child_journal_frozen must unfreeze the child subagent's journal directory (not only parent).
	parentDB := filepath.Join(workDir, "parent-child-frozen.sqlite")
	parentJDir := filepath.Join(workDir, "parent-j")
	childJDir := filepath.Join(workDir, "child-j")
	for _, dir := range []string{parentJDir, childJDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	childFrozen := filepath.Join(childJDir, "frozen")
	if err := os.WriteFile(childFrozen, []byte("child checksum mismatch"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Write a real durable session DB containing dura.subagents pointing to childJDir.
	rt, err := durable.Open(parentDB)
	if err != nil {
		t.Fatalf("durable.Open: %v", err)
	}
	treeState := orchestrate.SubagentTreeState{
		Agents: map[string]orchestrate.SubagentRecord{
			"child-1": {
				ID:         "child-1",
				Mode:       "workspace-write",
				DBPath:     filepath.Join(workDir, "child-1.sqlite"),
				JournalDir: childJDir,
			},
		},
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(orchestrate.SubagentsDocument, treeState)
	}); err != nil {
		_ = rt.Close()
		t.Fatalf("PutDocument(SubagentsDocument): %v", err)
	}
	_ = rt.Close()

	if err := d.Store().UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:  "sess-child-frozen",
		SessionDB:  parentDB,
		JournalDir: parentJDir,
		CWD:        workDir,
		Source:     "acp",
		State:      daemon.RunStateActive,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Store().TransitionNeedsAttention(ctx, "sess-child-frozen", "child_journal_frozen", "child checksum mismatch"); err != nil {
		t.Fatal(err)
	}

	apResp, apText, _ := c.promptText(sessionID, "/daemon approve sess-child-frozen resume")
	if apResp["error"] != nil || !strings.Contains(apText, "action=unfreeze") {
		t.Fatalf("/daemon approve child_journal_frozen resume failed: resp=%v text=%q", apResp, apText)
	}
	if _, statErr := os.Stat(childFrozen); !os.IsNotExist(statErr) {
		t.Fatalf("expected child frozen marker %s removed, statErr=%v", childFrozen, statErr)
	}
}

func TestACPSlashCommandsBtwCancelDuringPeerTurnAndRecallFallbackCap(t *testing.T) {
	mainStarted := make(chan struct{}, 1)
	releaseMain := make(chan struct{})
	btwStarted := make(chan struct{}, 1)

	prov := &cwScriptedProvider{
		cw: 64000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			switch {
			case strings.Contains(req.System, "/btw"):
				select {
				case btwStarted <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return agent.Reply{}, ctx.Err()
			case strings.Contains(req.System, "read-only memory recall assistant"):
				// Return empty text so /recall exercises fallback with huge query.
				return agent.Reply{Content: nil, StopReason: "stop"}, nil
			default:
				select {
				case mainStarted <- struct{}{}:
				default:
				}
				select {
				case <-releaseMain:
					return agent.Reply{Content: []agent.Block{{Type: "text", Text: "main-finished"}}, StopReason: "stop"}, nil
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
		},
	}

	d, workDir := startSlashTestDaemon(t, prov, "workspace-write")
	cA := dialSlashACPClient(t, d.ACPSocketPath())
	defer cA.close()
	cB := dialSlashACPClient(t, d.ACPSocketPath())
	defer cB.close()

	_, _ = cA.call("initialize", map[string]any{"protocolVersion": 1})
	_, _ = cB.call("initialize", map[string]any{"protocolVersion": 1})
	newResp, _ := cA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = cA.readNextNotification()
	_, _ = cB.call("session/load", map[string]any{"sessionId": sessionID, "cwd": workDir, "mcpServers": []any{}})
	_ = cB.readNextNotification()

	// 1. Conn A starts main turn; Conn B runs /btw and cancels ONLY its own /btw.
	mainDone := make(chan map[string]any, 1)
	go func() {
		r, _, _ := cA.promptText(sessionID, "slow main turn")
		mainDone <- r
	}()
	select {
	case <-mainStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for main turn to start")
	}

	btwDone := make(chan map[string]any, 1)
	go func() {
		r, _, _ := cB.promptText(sessionID, "/btw side question")
		btwDone <- r
	}()
	select {
	case <-btwStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for /btw to start")
	}

	// Send session/cancel notification from Conn B.
	cancelNotif, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/cancel",
		"params":  map[string]any{"sessionId": sessionID},
	})
	if _, err := cB.conn.Write(append(cancelNotif, '\n')); err != nil {
		t.Fatalf("write B session/cancel: %v", err)
	}

	select {
	case btwResp := <-btwDone:
		if btwResp["error"] != nil {
			t.Fatalf("expected cancelled stopReason for /btw, got error %v", btwResp["error"])
		}
		if btwResp["result"].(map[string]any)["stopReason"] != "cancelled" {
			t.Fatalf("expected /btw stopReason=cancelled, got %v", btwResp["result"])
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Conn B /btw cancellation")
	}

	// Main turn on Conn A must still be alive; releasing it must succeed with end_turn.
	close(releaseMain)
	select {
	case mainResp := <-mainDone:
		if mainResp["error"] != nil || mainResp["result"].(map[string]any)["stopReason"] != "end_turn" {
			t.Fatalf("Conn A main turn was unexpectedly disrupted by Conn B /btw cancel: %v", mainResp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Conn A main turn to finish")
	}

	// 2. Empty recall text + >4000-byte query must still respect 4000-byte UTF-8-safe cap.
	hugeQuery := strings.Repeat("超长查询参数", 400) // > 7200 bytes
	recResp, recText, _ := cA.promptText(sessionID, "/recall "+hugeQuery)
	if recResp["error"] != nil {
		t.Fatalf("/recall fallback failed: %v", recResp["error"])
	}
	body := strings.TrimSuffix(strings.TrimPrefix(recText, "<dura-memory>\n"), "\n</dura-memory>")
	if len(body) > 4000 {
		t.Fatalf("/recall fallback body exceeded 4000 bytes: got %d", len(body))
	}
	if !utf8.ValidString(body) {
		t.Fatal("/recall fallback body invalid UTF-8")
	}
	if !strings.HasPrefix(body, "No relevant memories found for:") {
		t.Fatalf("unexpected fallback body prefix: %q", body[:min(len(body), 60)])
	}
}
