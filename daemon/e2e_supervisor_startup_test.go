package daemon_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/sdk"
)

const (
	e2e4aDuradReadyLine   = "DURAD_READY"
	e2e4BarrierReadyLine  = "READY_FOR_SIGKILL"
	e2e4bOriginalContent  = "alpha\nversion = 1\nomega\n"
	e2e4bExpectedContent  = "alpha\nversion = 2\nomega\n"
	e2e4bEditArgsTemplate = `{"path":"target.txt","edits":[{"oldText":"version = 1","newText":"version = 2"}]}`
)

// e2eBarrierReadTool is a thin pass-through wrapper around the production
// codingtools "read" tool. Both crash and recovery processes use the exact same
// Go type so recovered tool fingerprints match verbatim.
type e2eBarrierReadTool struct {
	inner             agent.Tool
	crashBeforeReturn bool
}

func (w *e2eBarrierReadTool) Spec() agent.ToolSpec { return w.inner.Spec() }

func (w *e2eBarrierReadTool) ReplayPolicy() durable.ReplayPolicy {
	if rp, ok := w.inner.(durable.ToolReplayPolicy); ok {
		return rp.ReplayPolicy()
	}
	if rs, ok := w.inner.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
		return durable.ReplaySafe
	}
	return durable.ReplayUnsafe
}

func (w *e2eBarrierReadTool) DurableToolVersion() string {
	if v, ok := w.inner.(durablesession.ToolVersion); ok {
		return v.DurableToolVersion()
	}
	return "1"
}

func (w *e2eBarrierReadTool) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	blocks, err := w.inner.Execute(ctx, raw, update)
	if err != nil {
		return nil, err
	}
	if w.crashBeforeReturn {
		// At this point the durable tool intent is committed to SQLite WAL,
		// while the tool receipt has NOT been written yet.
		fmt.Println(e2e4BarrierReadyLine)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return blocks, nil
}

// e2eUnsafeHTTPCountTool simulates a ReplayUnsafe external irreversible side
// effect by posting to an external local HTTP counter server before hitting the
// pre-receipt SIGKILL barrier.
type e2eUnsafeHTTPCountTool struct {
	counterURL        string
	crashBeforeReturn bool
}

func (u *e2eUnsafeHTTPCountTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "unsafe_http_side_effect",
		Description: "ReplayUnsafe tool invoking an external HTTP side effect",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"tag":{"type":"string"}},"required":["tag"]}`),
	}
}

func (u *e2eUnsafeHTTPCountTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (u *e2eUnsafeHTTPCountTool) DurableToolVersion() string { return "v1" }

func (u *e2eUnsafeHTTPCountTool) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.counterURL, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if closeErr := resp.Body.Close(); closeErr != nil {
		return nil, closeErr
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("counter server returned HTTP %d", resp.StatusCode)
	}
	if u.crashBeforeReturn {
		// Intent is in SQLite WAL, external side effect executed (+1), receipt not yet committed.
		fmt.Println(e2e4BarrierReadyLine)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return []agent.Block{{Type: "text", Text: "side_effect_done"}}, nil
}

// e2eBarrierEditTool is a thin pass-through wrapper around the production
// toolruntime-assembled codingtools "edit" + real FileJournal tool.
type e2eBarrierEditTool struct {
	inner             agent.Tool
	crashBeforeReturn bool
	onAfterRecover    func(intent durable.ToolIntent)
	onBeforeExec      func()
}

func (w *e2eBarrierEditTool) Spec() agent.ToolSpec { return w.inner.Spec() }

func (w *e2eBarrierEditTool) ReplayPolicy() durable.ReplayPolicy {
	return w.inner.(durable.ToolReplayPolicy).ReplayPolicy()
}

func (w *e2eBarrierEditTool) DurableToolVersion() string {
	return w.inner.(durablesession.ToolVersion).DurableToolVersion()
}

func (w *e2eBarrierEditTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	type resolver interface {
		ResolveContainedPath(json.RawMessage) (string, error)
	}
	return w.inner.(resolver).ResolveContainedPath(args)
}

func (w *e2eBarrierEditTool) ToolRecovery() *durable.ToolRecovery {
	type contained interface {
		ToolRecovery() *durable.ToolRecovery
	}
	base := w.inner.(contained).ToolRecovery()
	if base == nil {
		return nil
	}
	return &durable.ToolRecovery{
		Prepare: base.Prepare,
		Recover: func(ctx context.Context, intent durable.ToolIntent) error {
			if err := base.Recover(ctx, intent); err != nil {
				return err
			}
			if w.onAfterRecover != nil {
				w.onAfterRecover(intent)
			}
			return nil
		},
		Cleanup: base.Cleanup,
	}
}

func (w *e2eBarrierEditTool) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	if w.onBeforeExec != nil {
		w.onBeforeExec()
	}
	blocks, err := w.inner.Execute(ctx, raw, update)
	if err != nil {
		return nil, err
	}
	if w.crashBeforeReturn {
		// Production edit has already atomically replaced A -> B on disk,
		// while the durable tool receipt has NOT been written yet.
		fmt.Println(e2e4BarrierReadyLine)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return blocks, nil
}

func buildProductionReadTool(ctx context.Context, workDir string, crashBeforeReturn bool) (*e2eBarrierReadTool, func() error, error) {
	cand, err := toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD: workDir,
		Policy: policy.EffectivePolicy{
			SandboxMode: policy.SandboxDangerFullAccess,
			ToolFilter:  policy.ToolFilter{ToolsExplicit: true, Tools: []string{"read"}},
		},
	})
	if err != nil {
		return nil, nil, err
	}
	if len(cand.Tools) != 1 || cand.Tools[0].Spec().Name != "read" {
		_ = cand.Close()
		return nil, nil, fmt.Errorf("expected single production read tool, got %d tools", len(cand.Tools))
	}
	wrapped := &e2eBarrierReadTool{
		inner:             cand.Tools[0],
		crashBeforeReturn: crashBeforeReturn,
	}
	if wrapped.ReplayPolicy() != durable.ReplaySafe {
		_ = cand.Close()
		return nil, nil, fmt.Errorf("expected production read tool ReplaySafe, got %q", wrapped.ReplayPolicy())
	}
	return wrapped, cand.Close, nil
}

func buildProductionEditTool(
	ctx context.Context,
	workDir, journalDir string,
	crashBeforeReturn bool,
	onAfterRecover func(durable.ToolIntent),
	onBeforeExec func(),
) (*e2eBarrierEditTool, *filejournal.Journal, func() error, error) {
	var openedJournal *filejournal.Journal
	cand, err := toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD: workDir,
		Policy: policy.EffectivePolicy{
			SandboxMode: policy.SandboxDangerFullAccess,
			ToolFilter:  policy.ToolFilter{ToolsExplicit: true, Tools: []string{"edit"}},
		},
		OpenJournal: func(cwd string) (*filejournal.Journal, string, bool, error) {
			j, jErr := filejournal.Open(cwd, journalDir)
			if jErr != nil {
				return nil, "", false, jErr
			}
			openedJournal = j
			return j, "", false, nil
		},
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if len(cand.Tools) != 1 || cand.Tools[0].Spec().Name != "edit" {
		_ = cand.Close()
		return nil, nil, nil, fmt.Errorf("expected single production edit tool, got %d tools", len(cand.Tools))
	}
	wrapped := &e2eBarrierEditTool{
		inner:             cand.Tools[0],
		crashBeforeReturn: crashBeforeReturn,
		onAfterRecover:    onAfterRecover,
		onBeforeExec:      onBeforeExec,
	}
	if wrapped.ReplayPolicy() != durable.ReplayContained {
		_ = cand.Close()
		return nil, nil, nil, fmt.Errorf("expected production edit tool ReplayContained, got %q", wrapped.ReplayPolicy())
	}
	return wrapped, openedJournal, cand.Close, nil
}

// TestE2E4aDuradSubprocessHelper runs a real durad process (daemon.Start + d.Run)
// for paired SIGKILL and startup-supervisor recovery testing.
func TestE2E4aDuradSubprocessHelper(t *testing.T) {
	if os.Getenv("DURA_E2E4A_SUBPROC") != "1" {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	phase := os.Getenv("DURA_E2E4A_PHASE")
	group := os.Getenv("DURA_E2E4A_GROUP")
	dataDir := os.Getenv("DURA_E2E4A_DATA_DIR")
	homeDir := os.Getenv("DURA_E2E4A_HOME")
	workDir := os.Getenv("DURA_E2E4A_WORKDIR")
	counterURL := os.Getenv("DURA_E2E4A_COUNTER_URL")
	roundTag := os.Getenv("DURA_E2E4A_ROUND_TAG")
	tickMs, err := strconv.Atoi(os.Getenv("DURA_E2E4A_TICK_MS"))
	if err != nil || tickMs <= 0 {
		tickMs = 25
	}

	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(homeDir, "memory"))

	crashBeforeReturn := phase == "crash"
	var (
		tools  []agent.Tool
		closer func() error
		prov   agent.Provider
	)
	switch group {
	case "replay_safe":
		readTool, c, bErr := buildProductionReadTool(ctx, workDir, crashBeforeReturn)
		if bErr != nil {
			t.Fatalf("buildProductionReadTool: %v", bErr)
		}
		closer = c
		tools = []agent.Tool{readTool}
		prov = &scriptedProvider{handler: func(_ int, req agent.Request) (agent.Reply, error) {
			if toolOut, ok := lastToolResultText(req.Messages); ok {
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "safe-recovered:" + strings.TrimSpace(toolOut)}},
					StopReason: "stop",
				}, nil
			}
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-read-" + roundTag,
					Name:      "read",
					Arguments: json.RawMessage(`{"path":"target.txt"}`),
				}},
				StopReason: "tool_use",
			}, nil
		}}

	case "replay_unsafe":
		unsafeTool := &e2eUnsafeHTTPCountTool{
			counterURL:        counterURL,
			crashBeforeReturn: crashBeforeReturn,
		}
		tools = []agent.Tool{unsafeTool}
		prov = &scriptedProvider{handler: func(_ int, req agent.Request) (agent.Reply, error) {
			if hasToolResult(req.Messages) {
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "unsafe-acked-completed:" + roundTag}},
					StopReason: "stop",
				}, nil
			}
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-unsafe-" + roundTag,
					Name:      "unsafe_http_side_effect",
					Arguments: json.RawMessage(fmt.Sprintf(`{"tag":%q}`, roundTag)),
				}},
				StopReason: "tool_use",
			}, nil
		}}

	default:
		t.Fatalf("unknown DURA_E2E4A_GROUP %q", group)
	}
	if closer != nil {
		defer func() {
			if cErr := closer(); cErr != nil {
				t.Errorf("close tool candidate: %v", cErr)
			}
		}()
	}

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		Model:              "test-model",
		DefaultSandboxMode: "danger-full-access",
		SessionFactory:     &customToolSessionFactory{prov: prov, tools: tools},
		DisableMemoryLoops: true,
		TickInterval:       time.Duration(tickMs) * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start(%s/%s): %v", group, phase, err)
	}
	fmt.Println(e2e4aDuradReadyLine)
	if runErr := d.Run(ctx); runErr != nil {
		t.Fatalf("d.Run(%s/%s): %v", group, phase, runErr)
	}
}

// TestE2E4bProductionEditSubprocessHelper runs a real process executing the
// production toolruntime-assembled "edit" tool + FileJournal and blocks at the
// post-atomic-rename / pre-receipt barrier awaiting real SIGKILL.
func TestE2E4bProductionEditSubprocessHelper(t *testing.T) {
	if os.Getenv("DURA_E2E4B_SUBPROC") != "1" {
		return
	}
	ctx := context.Background()
	homeDir := os.Getenv("DURA_E2E4B_HOME")
	workDir := os.Getenv("DURA_E2E4B_WORKDIR")
	dbPath := os.Getenv("DURA_E2E4B_DB")
	journalDir := os.Getenv("DURA_E2E4B_JOURNAL")
	turnKey := os.Getenv("DURA_E2E4B_TURNKEY")

	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", filepath.Join(homeDir, "data"))
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(homeDir, "memory"))

	editTool, _, closer, err := buildProductionEditTool(ctx, workDir, journalDir, true, nil, nil)
	if err != nil {
		t.Fatalf("buildProductionEditTool: %v", err)
	}
	defer func() {
		if cErr := closer(); cErr != nil {
			t.Errorf("close candidate: %v", cErr)
		}
	}()

	prov := &scriptedProvider{handler: func(_ int, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content: []agent.Block{{
				Type:      "tool_call",
				ID:        "call-prod-edit-1",
				Name:      "edit",
				Arguments: json.RawMessage(e2e4bEditArgsTemplate),
			}},
			StopReason: "tool_use",
		}, nil
	}}

	s, err := durablesession.Open(ctx, dbPath, sdk.Config{
		CWD:      workDir,
		Provider: prov,
		Model:    "test-model",
		Tools:    []agent.Tool{editTool},
		Controls: sdk.NewControls(false),
	})
	if err != nil {
		t.Fatalf("durablesession.Open: %v", err)
	}
	defer func() {
		if cErr := s.Close(); cErr != nil {
			t.Errorf("session.Close: %v", cErr)
		}
	}()

	if err := s.PromptMessageWithKey(ctx, turnKey, agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: "update version in target.txt"}},
	}); err != nil {
		t.Fatalf("PromptMessageWithKey: %v", err)
	}
}

func lastToolResultText(msgs []agent.Message) (string, bool) {
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role != "tool" {
			continue
		}
		var sb strings.Builder
		for _, blk := range msgs[i].Content {
			if blk.Text != "" {
				sb.WriteString(blk.Text)
			}
		}
		return sb.String(), true
	}
	return "", false
}

func hasToolResult(msgs []agent.Message) bool {
	_, ok := lastToolResultText(msgs)
	return ok
}

func waitForLine(t *testing.T, r *bufio.Reader, want string, timeout time.Duration) {
	t.Helper()
	ch := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				errCh <- fmt.Errorf("read %q: %w (last=%q)", want, err, line)
				return
			}
			trimmed := strings.TrimSpace(line)
			if trimmed == want {
				ch <- trimmed
				return
			}
		}
	}()
	select {
	case <-ch:
		return
	case err := <-errCh:
		t.Fatalf("failed waiting for %q: %v", want, err)
	case <-time.After(timeout):
		t.Fatalf("timed out after %s waiting for %q", timeout, want)
	}
}

func assertKilledBySIGKILL(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("send SIGKILL: %v", err)
	}
	waitErr := cmd.Wait()
	if waitErr == nil {
		t.Fatalf("expected non-nil wait error after SIGKILL")
	}
	if cmd.ProcessState == nil {
		t.Fatalf("expected ProcessState after Wait")
	}
	ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("expected syscall.WaitStatus, got %T", cmd.ProcessState.Sys())
	}
	if !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("expected child terminated by SIGKILL, got signaled=%v signal=%v waitErr=%v", ws.Signaled(), ws.Signal(), waitErr)
	}
}

func killAndWaitIfRunning(cmd *exec.Cmd, stderr *bytes.Buffer, t *testing.T) {
	if cmd == nil || cmd.Process == nil || cmd.ProcessState != nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGKILL)
	_ = cmd.Wait()
	if stderr != nil && stderr.Len() > 0 {
		t.Logf("subprocess stderr on cleanup:\n%s", stderr.String())
	}
}

func startDuradSubprocess(t *testing.T, env []string) (*exec.Cmd, *bufio.Reader, *bytes.Buffer) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestE2E4aDuradSubprocessHelper$")
	cmd.Env = append(os.Environ(), env...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start durad subprocess: %v", err)
	}
	t.Cleanup(func() {
		killAndWaitIfRunning(cmd, &stderr, t)
	})
	reader := bufio.NewReader(stdout)
	waitForLine(t, reader, e2e4aDuradReadyLine, 10*time.Second)
	return cmd, reader, &stderr
}

func stopGracefullyOnCleanup(t *testing.T, cmd *exec.Cmd, stderr *bytes.Buffer) {
	t.Helper()
	t.Cleanup(func() {
		if cmd == nil || cmd.Process == nil || cmd.ProcessState != nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Signal(syscall.SIGKILL)
			<-done
			if stderr != nil && stderr.Len() > 0 {
				t.Logf("durad subprocess stderr:\n%s", stderr.String())
			}
		}
	})
}

func findSupervisedRun(status daemon.StatusResponse, sessionID string) (daemon.SupervisedRun, bool) {
	for _, r := range status.SupervisedRuns {
		if r.SessionID == sessionID {
			return r, true
		}
	}
	return daemon.SupervisedRun{}, false
}

func inspectSessionRaw(t *testing.T, ctx context.Context, dbPath string) durable.RawInspection {
	t.Helper()
	owner, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatalf("AcquireOwnership(%s): %v", dbPath, err)
	}
	raw, err := owner.InspectRaw(ctx)
	if closeErr := owner.Close(); closeErr != nil {
		t.Fatalf("owner.Close(%s): %v", dbPath, closeErr)
	}
	if err != nil {
		t.Fatalf("InspectRaw(%s): %v", dbPath, err)
	}
	return raw
}

// TestE2ESupervisorStartupPairedSIGKILL verifies real durad startup supervisor
// triage (runSupervisorLoop -> ReconcileSupervisedRuns -> CheckRecoverySafety)
// across 3 rounds each for paired ReplaySafe and ReplayUnsafe tool paths using
// real durad child processes and real syscall.SIGKILL.
func TestE2ESupervisorStartupPairedSIGKILL(t *testing.T) {
	t.Parallel()
	rounds := 1
	if raw := os.Getenv("DURA_STRESS_ROUNDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			t.Fatalf("invalid DURA_STRESS_ROUNDS=%q", raw)
		}
		rounds = n
	}
	t.Run("ReplaySafe_ProductionRead", func(t *testing.T) {
		t.Parallel()
		for round := 1; round <= rounds; round++ {
			t.Run(fmt.Sprintf("Round%d", round), func(t *testing.T) {
				runPairedReplaySafeRound(t, round)
			})
		}
	})

	t.Run("ReplayUnsafe_ExternalHTTPCount", func(t *testing.T) {
		t.Parallel()
		for round := 1; round <= rounds; round++ {
			t.Run(fmt.Sprintf("Round%d", round), func(t *testing.T) {
				runPairedReplayUnsafeRound(t, round)
			})
		}
	})
}

func runPairedReplaySafeRound(t *testing.T, round int) {
	t.Helper()
	ctx := t.Context()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	expectedPayload := fmt.Sprintf("read-payload-round-%d", round)
	if err := os.WriteFile(filepath.Join(workDir, "target.txt"), []byte(expectedPayload+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	roundTag := fmt.Sprintf("safe-r%d", round)

	// 1. Launch real durad #1 and trigger a supervised session executing production "read".
	baseEnv := []string{
		"HOME=" + homeDir,
		"DURA_DATA_DIR=" + dataDir,
		"DURA_MEMORY_DIR=" + filepath.Join(homeDir, "memory"),
		"DURA_E2E4A_SUBPROC=1",
		"DURA_E2E4A_GROUP=replay_safe",
		"DURA_E2E4A_DATA_DIR=" + dataDir,
		"DURA_E2E4A_HOME=" + homeDir,
		"DURA_E2E4A_WORKDIR=" + workDir,
		"DURA_E2E4A_ROUND_TAG=" + roundTag,
	}
	cmd1, reader1, _ := startDuradSubprocess(t, append(baseEnv,
		"DURA_E2E4A_PHASE=crash",
		"DURA_E2E4A_TICK_MS=50",
	))

	client := dialACPClient(t, filepath.Join(dataDir, "acp.sock"))
	initRes := client.call("initialize", map[string]any{"protocolVersion": 1})
	if initRes["error"] != nil {
		t.Fatalf("initialize error: %v", initRes["error"])
	}
	newRes := client.call("session/new", map[string]any{"cwd": workDir})
	if newRes["error"] != nil {
		t.Fatalf("session/new error: %v", newRes["error"])
	}
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)

	// Fire prompt asynchronously; it will block inside read's pre-receipt barrier.
	client.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "read target.txt"}},
		},
	})

	// 2. Wait for exact barrier (intent committed in WAL, receipt not yet written), then real SIGKILL.
	waitForLine(t, reader1, e2e4BarrierReadyLine, 10*time.Second)
	assertKilledBySIGKILL(t, cmd1)
	client.close()

	// Inspect persisted daemon.db & session SQLite WAL prior to restart.
	st, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	preRun, ok, err := st.GetSupervisedRun(ctx, sessionID)
	if closeErr := st.Close(); closeErr != nil {
		t.Fatalf("store.Close: %v", closeErr)
	}
	if err != nil || !ok {
		t.Fatalf("expected supervised run %q in daemon.db, ok=%v err=%v", sessionID, ok, err)
	}
	if preRun.State != daemon.RunStateActive {
		t.Fatalf("expected active run after SIGKILL, got state=%q", preRun.State)
	}

	raw := inspectSessionRaw(t, ctx, preRun.SessionDB)
	inFlight := raw.InFlightTools()
	if len(inFlight) != 1 || inFlight[0].ReplayPolicy != durable.ReplaySafe || inFlight[0].Status != durable.ToolIntentStatus {
		t.Fatalf("expected 1 in-flight ReplaySafe intent without receipt, got %+v", inFlight)
	}

	readTool, closer, err := buildProductionReadTool(ctx, workDir, false)
	if err != nil {
		t.Fatalf("buildProductionReadTool: %v", err)
	}
	verdict := daemon.CheckRecoverySafety(ctx, daemon.SafetyCheckInput{
		SessionDB:               preRun.SessionDB,
		JournalDir:              preRun.JournalDir,
		Raw:                     raw,
		LiveToolsCandidates:     []daemon.ToolCandidate{{Name: "active", Tools: []agent.Tool{readTool}}},
		RequireFingerprintCheck: true,
	})
	if cErr := closer(); cErr != nil {
		t.Fatalf("close candidate: %v", cErr)
	}
	if !verdict.Safe {
		t.Fatalf("expected CheckRecoverySafety().Safe == true for ReplaySafe tool, got %+v", verdict)
	}

	// 3. Launch fresh external durad #2 pointing at the same dataDir with a long
	// tick (10s) so completion within 4s proves startup first-pass triage did the work.
	cmd2, _, stderr2 := startDuradSubprocess(t, append(baseEnv,
		"DURA_E2E4A_PHASE=recover",
		"DURA_E2E4A_TICK_MS=10000",
	))
	stopGracefullyOnCleanup(t, cmd2, stderr2)

	// 4. Assert startup supervisor auto-resumes to RunStateCompleted with full output.
	var (
		finalRun   daemon.SupervisedRun
		lastStatus daemon.StatusResponse
		lastErr    error
	)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		status, fErr := daemon.FetchStatus(ctx, dataDir)
		lastErr = fErr
		if fErr == nil {
			lastStatus = status
			if r, found := findSupervisedRun(status, sessionID); found {
				finalRun = r
				if r.State == daemon.RunStateNeedsAttention || r.State == daemon.RunStateFailed {
					logs, _ := daemon.FetchLogs(ctx, dataDir, 30, "")
					t.Fatalf("unexpected non-completed state=%s reason=%s err=%s logs=%+v", r.State, r.Reason, r.LastError, logs)
				}
				if r.State == daemon.RunStateCompleted {
					break
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalRun.State != daemon.RunStateCompleted {
		logs, _ := daemon.FetchLogs(ctx, dataDir, 30, "")
		t.Fatalf("timed out waiting for ReplaySafe startup auto-resume completed: lastRun=%+v lastErr=%v statusRuns=%+v logs=%+v stderr2=%s", finalRun, lastErr, lastStatus.SupervisedRuns, logs, stderr2.String())
	}
	if finalRun.IncidentSeq != 0 || finalRun.Reason != "" {
		t.Fatalf("expected clean completion without incidents, got run=%+v", finalRun)
	}

	snap, err := durablesession.ReadTranscriptSnapshot(ctx, preRun.SessionDB)
	if err != nil {
		t.Fatalf("ReadTranscriptSnapshot: %v", err)
	}
	wantText := "safe-recovered:" + expectedPayload
	if !transcriptContainsText(snap, wantText) {
		t.Fatalf("expected final transcript to contain %q, got entries=%+v", wantText, snap.Entries)
	}
}

func runPairedReplayUnsafeRound(t *testing.T, round int) {
	t.Helper()
	ctx := t.Context()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	var sideEffectCount atomic.Int64
	counterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sideEffectCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(counterSrv.Close)

	roundTag := fmt.Sprintf("unsafe-r%d", round)
	baseEnv := []string{
		"HOME=" + homeDir,
		"DURA_DATA_DIR=" + dataDir,
		"DURA_MEMORY_DIR=" + filepath.Join(homeDir, "memory"),
		"DURA_E2E4A_SUBPROC=1",
		"DURA_E2E4A_GROUP=replay_unsafe",
		"DURA_E2E4A_DATA_DIR=" + dataDir,
		"DURA_E2E4A_HOME=" + homeDir,
		"DURA_E2E4A_WORKDIR=" + workDir,
		"DURA_E2E4A_COUNTER_URL=" + counterSrv.URL,
		"DURA_E2E4A_ROUND_TAG=" + roundTag,
	}

	// 1. Launch real durad #1 and trigger ReplayUnsafe tool until post-side-effect / pre-receipt barrier.
	cmd1, reader1, _ := startDuradSubprocess(t, append(baseEnv,
		"DURA_E2E4A_PHASE=crash",
		"DURA_E2E4A_TICK_MS=50",
	))

	client := dialACPClient(t, filepath.Join(dataDir, "acp.sock"))
	initRes := client.call("initialize", map[string]any{"protocolVersion": 1})
	if initRes["error"] != nil {
		t.Fatalf("initialize error: %v", initRes["error"])
	}
	newRes := client.call("session/new", map[string]any{"cwd": workDir})
	if newRes["error"] != nil {
		t.Fatalf("session/new error: %v", newRes["error"])
	}
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)

	client.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "fire external side effect"}},
		},
	})

	waitForLine(t, reader1, e2e4BarrierReadyLine, 10*time.Second)
	if got := sideEffectCount.Load(); got != 1 {
		t.Fatalf("expected external counter == 1 at SIGKILL barrier, got %d", got)
	}
	assertKilledBySIGKILL(t, cmd1)
	client.close()

	st, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	preRun, ok, err := st.GetSupervisedRun(ctx, sessionID)
	if closeErr := st.Close(); closeErr != nil {
		t.Fatalf("store.Close: %v", closeErr)
	}
	if err != nil || !ok {
		t.Fatalf("expected supervised run %q in daemon.db, ok=%v err=%v", sessionID, ok, err)
	}
	raw := inspectSessionRaw(t, ctx, preRun.SessionDB)
	inFlight := raw.InFlightTools()
	if len(inFlight) != 1 || inFlight[0].ReplayPolicy != durable.ReplayUnsafe || inFlight[0].Status != durable.ToolIntentStatus {
		t.Fatalf("expected 1 in-flight ReplayUnsafe intent without receipt, got %+v", inFlight)
	}
	intentID := inFlight[0].IntentID

	// Verify direct CheckRecoverySafety verdict matches supervisor expectation.
	verdict := daemon.CheckRecoverySafety(ctx, daemon.SafetyCheckInput{
		SessionDB:  preRun.SessionDB,
		JournalDir: preRun.JournalDir,
		Raw:        raw,
	})
	if verdict.Safe || verdict.Reason != "replay_unsafe_interrupted" {
		t.Fatalf("expected CheckRecoverySafety Safe=false reason=replay_unsafe_interrupted, got %+v", verdict)
	}

	// 2. Launch fresh external durad #2 pointing at the same dataDir.
	cmd2, _, stderr2 := startDuradSubprocess(t, append(baseEnv,
		"DURA_E2E4A_PHASE=recover",
		"DURA_E2E4A_TICK_MS=25",
	))
	stopGracefullyOnCleanup(t, cmd2, stderr2)

	// 3. Assert supervisor blocks run in needs_attention with replay_unsafe_interrupted and 0 blind replay.
	waitForCondition(t, 5*time.Second, "ReplayUnsafe blocked in needs_attention", func() bool {
		status, fErr := daemon.FetchStatus(ctx, dataDir)
		if fErr != nil {
			return false
		}
		r, found := findSupervisedRun(status, sessionID)
		return found && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted" && r.IncidentSeq == 1
	})

	if got := sideEffectCount.Load(); got != 1 {
		t.Fatalf("ReplayUnsafe blind replay detected after restart: counter=%d, want strictly 1", got)
	}

	// Confirm the intent remains blocked in SQLite WAL before approval.
	rawBlocked := inspectSessionRaw(t, ctx, preRun.SessionDB)
	if blocked := rawBlocked.InFlightTools(); len(blocked) != 1 || blocked[0].IntentID != intentID {
		t.Fatalf("expected intent %s to remain blocked before approval, got %+v", intentID, blocked)
	}

	// Confirm supervisor audit logs recorded needs_attention with reason replay_unsafe_interrupted.
	logs, err := daemon.FetchLogs(ctx, dataDir, 50, "supervisor")
	if err != nil {
		t.Fatalf("FetchLogs: %v", err)
	}
	foundAudit := false
	for _, ev := range logs {
		if ev.SessionID == sessionID && ev.Kind == "needs_attention" && strings.Contains(ev.Error, intentID) {
			foundAudit = true
			break
		}
	}
	if !foundAudit {
		t.Fatalf("expected supervisor needs_attention audit log referencing %s, got %+v", intentID, logs)
	}

	// 4. Human ack-interrupted via real daemon/CLI HTTP approve path.
	updated, err := daemon.SendApprove(ctx, dataDir, daemon.ApproveRequest{
		SessionDB: preRun.SessionDB,
		Action:    "ack-interrupted",
		Intents:   []string{intentID},
	})
	if err != nil {
		t.Fatalf("SendApprove: %v", err)
	}
	if !updated.AcknowledgedIntentSet()[intentID] {
		t.Fatalf("expected %s persisted in acknowledged intents, got %s", intentID, updated.AcknowledgedIntentsJSON)
	}

	waitForCondition(t, 5*time.Second, "ReplayUnsafe completed after ack-interrupted", func() bool {
		status, fErr := daemon.FetchStatus(ctx, dataDir)
		if fErr != nil {
			return false
		}
		r, found := findSupervisedRun(status, sessionID)
		return found && r.State == daemon.RunStateCompleted
	})

	if got := sideEffectCount.Load(); got != 1 {
		t.Fatalf("ReplayUnsafe re-executed after ack-interrupted: counter=%d, want strictly 1", got)
	}
	snap, err := durablesession.ReadTranscriptSnapshot(ctx, preRun.SessionDB)
	if err != nil {
		t.Fatalf("ReadTranscriptSnapshot: %v", err)
	}
	wantText := "unsafe-acked-completed:" + roundTag
	if !transcriptContainsText(snap, wantText) {
		t.Fatalf("expected final transcript to contain %q, got entries=%+v", wantText, snap.Entries)
	}
}

func transcriptContainsText(snap durablesession.TranscriptSnapshot, want string) bool {
	for _, entry := range snap.Entries {
		if entry.Message == nil {
			continue
		}
		for _, blk := range entry.Message.Content {
			if strings.Contains(blk.Text, want) {
				return true
			}
		}
	}
	return false
}

func runProductionEditSIGKILLSubproc(t *testing.T, homeDir, workDir, dbPath, journalDir, turnKey string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestE2E4bProductionEditSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"DURA_E2E4B_SUBPROC=1",
		"DURA_E2E4B_HOME="+homeDir,
		"DURA_E2E4B_WORKDIR="+workDir,
		"DURA_E2E4B_DB="+dbPath,
		"DURA_E2E4B_JOURNAL="+journalDir,
		"DURA_E2E4B_TURNKEY="+turnKey,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start edit subprocess: %v", err)
	}
	t.Cleanup(func() {
		killAndWaitIfRunning(cmd, &stderr, t)
	})
	waitForLine(t, bufio.NewReader(stdout), e2e4BarrierReadyLine, 10*time.Second)
	assertKilledBySIGKILL(t, cmd)

	// Verify production edit atomically replaced A -> B on disk before SIGKILL.
	targetPath := filepath.Join(workDir, "target.txt")
	gotDisk, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("read target.txt after SIGKILL: %v", err)
	}
	if string(gotDisk) != e2e4bExpectedContent {
		t.Fatalf("expected production edit to have atomically written B=%q before SIGKILL, got %q (stderr=%s)", e2e4bExpectedContent, string(gotDisk), stderr.String())
	}

	// Verify in-flight ReplayContained intent and FileJournal preimage A on disk.
	raw := inspectSessionRaw(t, t.Context(), dbPath)
	inFlight := raw.InFlightTools()
	if len(inFlight) != 1 || inFlight[0].Name != "edit" || inFlight[0].ReplayPolicy != durable.ReplayContained || inFlight[0].Status != durable.ToolIntentStatus {
		t.Fatalf("expected 1 in-flight ReplayContained edit intent, got %+v", inFlight)
	}
	snapRef := inFlight[0].SnapshotRef
	if snapRef == "" {
		t.Fatalf("expected non-empty FileJournal SnapshotRef in edit intent, got %+v", inFlight[0])
	}
	preimagePath := filepath.Join(journalDir, "file-journal", snapRef, "preimage")
	preimageBytes, err := os.ReadFile(preimagePath)
	if err != nil {
		t.Fatalf("read FileJournal preimage %s: %v", preimagePath, err)
	}
	if string(preimageBytes) != e2e4bOriginalContent {
		t.Fatalf("FileJournal preimage = %q, want original A=%q", string(preimageBytes), e2e4bOriginalContent)
	}
	return snapRef
}

// TestE2EProductionEditFileJournalSIGKILL hardens J2a using the real production
// toolruntime-assembled codingtools "edit" tool + real FileJournal with only a
// thin pass-through barrier wrapper and real syscall.SIGKILL.
func TestE2EProductionEditFileJournalSIGKILL(t *testing.T) {
	t.Run("ReplayContained_AutoRollbackAndSingleReplay", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		dataDir := filepath.Join(root, "data")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("HOME", homeDir)
		t.Setenv("DURA_DATA_DIR", dataDir)
		t.Setenv("DURA_MEMORY_DIR", filepath.Join(homeDir, "memory"))

		targetPath := filepath.Join(workDir, "target.txt")
		if err := os.WriteFile(targetPath, []byte(e2e4bOriginalContent), 0o600); err != nil {
			t.Fatal(err)
		}
		dbPath := filepath.Join(root, "edit-contained.sqlite")
		journalDir := filepath.Join(root, "edit-journal")

		// 1-2. Real SIGKILL after production edit atomically writes A -> B and before receipt.
		_ = runProductionEditSIGKILLSubproc(t, homeDir, workDir, dbPath, journalDir, "turn-prod-edit-1")

		// 3. Restart via real durad supervisor with the same production edit + FileJournal wrapper.
		var (
			mu               sync.Mutex
			recoverCount     int
			diskAfterRecover string
			execCount        int
			diskBeforeReplay string
		)
		editTool, _, closer, err := buildProductionEditTool(
			ctx, workDir, journalDir, false,
			func(_ durable.ToolIntent) {
				b, rErr := os.ReadFile(targetPath)
				mu.Lock()
				defer mu.Unlock()
				recoverCount++
				if rErr == nil {
					diskAfterRecover = string(b)
				}
			},
			func() {
				b, rErr := os.ReadFile(targetPath)
				mu.Lock()
				defer mu.Unlock()
				execCount++
				if rErr == nil {
					diskBeforeReplay = string(b)
				}
			},
		)
		if err != nil {
			t.Fatalf("buildProductionEditTool: %v", err)
		}
		t.Cleanup(func() {
			if cErr := closer(); cErr != nil {
				t.Errorf("close candidate: %v", cErr)
			}
		})

		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:        "s-prod-edit",
			SessionDB:        dbPath,
			JournalDir:       journalDir,
			CWD:              workDir,
			Source:           "acp",
			State:            daemon.RunStateActive,
			Model:            "test-model",
			ActiveExecMode:   "danger-full-access",
			BaseTurnKey:      "turn-prod-edit-1",
			ActiveAttemptKey: "turn-prod-edit-1",
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &scriptedProvider{handler: func(_ int, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{
				Content:    []agent.Block{{Type: "text", Text: "production edit recovered"}},
				StopReason: "stop",
			}, nil
		}}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			Model:              "test-model",
			DefaultSandboxMode: "danger-full-access",
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{editTool}},
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		t.Cleanup(func() {
			if cErr := d.Close(); cErr != nil {
				t.Errorf("d.Close: %v", cErr)
			}
		})

		waitForCondition(t, 5*time.Second, "production edit recovery completed", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-prod-edit")
			if ok && (r.State == daemon.RunStateNeedsAttention || r.State == daemon.RunStateFailed) {
				t.Fatalf("unexpected recovery failure: state=%s reason=%s err=%s", r.State, r.Reason, r.LastError)
			}
			return ok && r.State == daemon.RunStateCompleted
		})

		mu.Lock()
		gotRecoverCount := recoverCount
		gotDiskAfterRecover := diskAfterRecover
		gotExecCount := execCount
		gotDiskBeforeReplay := diskBeforeReplay
		mu.Unlock()

		if gotRecoverCount != 1 {
			t.Fatalf("expected FileJournal Recover called once, got %d", gotRecoverCount)
		}
		if gotDiskAfterRecover != e2e4bOriginalContent {
			t.Fatalf("expected FileJournal Recover to restore original A=%q byte-for-byte, got %q", e2e4bOriginalContent, gotDiskAfterRecover)
		}
		if gotExecCount != 1 {
			t.Fatalf("expected production edit replayed exactly once, got %d", gotExecCount)
		}
		if gotDiskBeforeReplay != e2e4bOriginalContent {
			t.Fatalf("expected disk to hold restored A=%q right before edit replay, got %q", e2e4bOriginalContent, gotDiskBeforeReplay)
		}

		finalBytes, err := os.ReadFile(targetPath)
		if err != nil {
			t.Fatalf("read final target.txt: %v", err)
		}
		if string(finalBytes) != e2e4bExpectedContent {
			t.Fatalf("final target.txt = %q, want B=%q", string(finalBytes), e2e4bExpectedContent)
		}

		// Assert final WAL has strictly 1 completed receipt for the edit tool.
		finalRaw := inspectSessionRaw(t, ctx, dbPath)
		editReceipts := 0
		for _, rec := range finalRaw.Tools {
			if rec.Name == "edit" {
				editReceipts++
				if rec.Status != durable.ToolCompleted {
					t.Fatalf("expected edit receipt status=completed, got %+v", rec)
				}
			}
		}
		if editReceipts != 1 {
			t.Fatalf("expected strictly 1 edit tool receipt in final WAL, got %d (%+v)", editReceipts, finalRaw.Tools)
		}
	})

	// Layer 1 (strictly separated): Tampered preimage must cause runtime Resume
	// and CheckRecoverySafety to block strictly with 0 blind replay.
	t.Run("TamperedPreimage_BlocksResumeAndSafetyCheck_ZeroReplay", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		dataDir := filepath.Join(root, "data")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("HOME", homeDir)
		t.Setenv("DURA_DATA_DIR", dataDir)
		t.Setenv("DURA_MEMORY_DIR", filepath.Join(homeDir, "memory"))

		targetPath := filepath.Join(workDir, "target.txt")
		if err := os.WriteFile(targetPath, []byte(e2e4bOriginalContent), 0o600); err != nil {
			t.Fatal(err)
		}
		dbPath := filepath.Join(root, "edit-tampered.sqlite")
		journalDir := filepath.Join(root, "edit-journal-tampered")

		snapRef := runProductionEditSIGKILLSubproc(t, homeDir, workDir, dbPath, journalDir, "turn-prod-edit-tampered")

		// Externally tamper with the FileJournal preimage bytes so SHA-256 verification fails.
		preimagePath := filepath.Join(journalDir, "file-journal", snapRef, "preimage")
		if err := os.WriteFile(preimagePath, []byte("TAMPERED_PREIMAGE_CORRUPTED"), 0o600); err != nil {
			t.Fatalf("tamper preimage: %v", err)
		}

		var replayCalls atomic.Int32
		editTool, journal, closer, err := buildProductionEditTool(
			ctx, workDir, journalDir, false, nil,
			func() { replayCalls.Add(1) },
		)
		if err != nil {
			t.Fatalf("buildProductionEditTool: %v", err)
		}
		t.Cleanup(func() {
			if cErr := closer(); cErr != nil {
				t.Errorf("close candidate: %v", cErr)
			}
		})

		prov := &scriptedProvider{handler: func(_ int, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "should not reach"}}, StopReason: "stop"}, nil
		}}
		sess, err := durablesession.Open(ctx, dbPath, sdk.Config{
			CWD:      workDir,
			Provider: prov,
			Model:    "test-model",
			Tools:    []agent.Tool{editTool},
			Controls: sdk.NewControls(false),
		})
		if err != nil {
			t.Fatalf("durablesession.Open: %v", err)
		}
		// When pre-image rollback fails, the edit tool task faults with ErrJournalFrozen
		// and reports the faulted tool outcome back to the generation, which settles cleanly.
		if resumeErr := sess.Resume(ctx); resumeErr != nil {
			t.Fatalf("expected sess.Resume to settle cleanly after faulting the edit tool task, got %v", resumeErr)
		}
		if closeErr := sess.Close(); closeErr != nil {
			t.Fatalf("sess.Close: %v", closeErr)
		}
		if got := replayCalls.Load(); got != 0 {
			t.Fatalf("expected 0 blind edit replays on tampered preimage, got %d", got)
		}
		if !journal.IsFrozen() {
			t.Fatalf("expected FileJournal to be marked frozen after preimage tamper")
		}
		if !strings.Contains(journal.FreezeReason(), "SHA-256 mismatch") {
			t.Fatalf("expected freeze reason mentioning SHA-256 mismatch, got %q", journal.FreezeReason())
		}

		// Disk file must remain untouched (B), never overwritten with tampered bytes.
		diskNow, err := os.ReadFile(targetPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(diskNow) != e2e4bExpectedContent {
			t.Fatalf("expected target.txt untouched as B=%q after frozen block, got %q", e2e4bExpectedContent, string(diskNow))
		}

		// Verify the edit tool task faulted with ErrJournalFrozen rather than replaying,
		// and CheckRecoverySafety strictly blocks with reason=journal_frozen.
		raw := inspectSessionRaw(t, ctx, dbPath)
		foundFaulted := false
		for _, task := range raw.Tasks {
			if task.Status == durable.Faulted && strings.Contains(task.Error, filejournal.ErrJournalFrozen.Error()) {
				foundFaulted = true
				break
			}
		}
		if !foundFaulted {
			t.Fatalf("expected faulted tool task with ErrJournalFrozen on tampered preimage, got tasks=%+v", raw.Tasks)
		}
		verdict := daemon.CheckRecoverySafety(ctx, daemon.SafetyCheckInput{
			SessionDB:  dbPath,
			JournalDir: journalDir,
			Raw:        raw,
		})
		if verdict.Safe || verdict.Reason != "journal_frozen" {
			t.Fatalf("expected CheckRecoverySafety Safe=false reason=journal_frozen, got %+v", verdict)
		}
		if len(verdict.FrozenJournalDirs) != 1 || verdict.FrozenJournalDirs[0] != journalDir {
			t.Fatalf("expected FrozenJournalDirs=[%s], got %+v", journalDir, verdict.FrozenJournalDirs)
		}

		// Supervisor on restart must also block in needs_attention with 0 blind replay.
		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:        "s-prod-edit-frozen",
			SessionDB:        dbPath,
			JournalDir:       journalDir,
			CWD:              workDir,
			Source:           "acp",
			State:            daemon.RunStateActive,
			Model:            "test-model",
			ActiveExecMode:   "danger-full-access",
			BaseTurnKey:      "turn-prod-edit-tampered",
			ActiveAttemptKey: "turn-prod-edit-tampered",
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			Model:              "test-model",
			DefaultSandboxMode: "danger-full-access",
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{editTool}},
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		t.Cleanup(func() {
			if cErr := d.Close(); cErr != nil {
				t.Errorf("d.Close: %v", cErr)
			}
		})

		waitForCondition(t, 5*time.Second, "frozen journal run blocked in needs_attention", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-prod-edit-frozen")
			return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "journal_frozen"
		})
		if got := replayCalls.Load(); got != 0 {
			t.Fatalf("expected 0 blind edit replays under supervisor, got %d", got)
		}
	})

	// Layer 2 (strictly separated): Explicit operator call to FileJournal.RestoreFile
	// cleans a dirty workspace back to original A byte-for-byte (never conflated with
	// automatic rollback).
	t.Run("ExplicitRestoreFile_RestoresDirtyWorkspaceByteForByte", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("HOME", homeDir)
		t.Setenv("DURA_DATA_DIR", filepath.Join(root, "data"))
		t.Setenv("DURA_MEMORY_DIR", filepath.Join(homeDir, "memory"))

		targetPath := filepath.Join(workDir, "target.txt")
		if err := os.WriteFile(targetPath, []byte(e2e4bOriginalContent), 0o600); err != nil {
			t.Fatal(err)
		}
		dbPath := filepath.Join(root, "edit-explicit-restore.sqlite")
		journalDir := filepath.Join(root, "edit-journal-explicit")

		snapRef := runProductionEditSIGKILLSubproc(t, homeDir, workDir, dbPath, journalDir, "turn-prod-edit-explicit")

		// Simulate further external workspace corruption after crash.
		const dirtyWorkspace = "DIRTY_EXTERNAL_MUTATION\npartial-line"
		if err := os.WriteFile(targetPath, []byte(dirtyWorkspace), 0o600); err != nil {
			t.Fatalf("write dirty workspace: %v", err)
		}

		// Open the real FileJournal and explicitly invoke RestoreFile to clean the dirty workspace.
		j, err := filejournal.Open(workDir, journalDir)
		if err != nil {
			t.Fatalf("filejournal.Open: %v", err)
		}
		// Before explicit RestoreFile, workspace remains dirty.
		beforeRestore, err := os.ReadFile(targetPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(beforeRestore) != dirtyWorkspace {
			t.Fatalf("expected dirty workspace before explicit RestoreFile, got %q", string(beforeRestore))
		}

		if err := j.RestoreFile(ctx, snapRef); err != nil {
			t.Fatalf("explicit RestoreFile(%s): %v", snapRef, err)
		}
		afterRestore, err := os.ReadFile(targetPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(afterRestore, []byte(e2e4bOriginalContent)) {
			t.Fatalf("after explicit RestoreFile: got %q, want byte-for-byte original A=%q", string(afterRestore), e2e4bOriginalContent)
		}
	})
}
