package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
)

func startApprovalRecoveryDaemon(t *testing.T, dataDir, workDir string, toolCalls *atomic.Int64) *daemon.Daemon {
	t.Helper()
	home := filepath.Join(filepath.Dir(dataDir), "home")
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	prov := &cwScriptedProvider{cw: 128000, fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		if lastRole(req) == "tool" {
			toolCalls.Add(1)
			return textReply("done"), nil
		}
		return toolCallReply("approval-recovery", "write", map[string]any{"path": "proposed.txt", "content": "draft"}), nil
	}}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir: home, Provider: prov, Model: "test-model", DefaultSandboxMode: "workspace-write",
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &noopSandboxRunner{}, nil
		},
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir: dataDir, HomeDir: home, DefaultCWD: workDir, Model: "test-model",
		DefaultSandboxMode: "workspace-write", SessionFactory: factory,
		DisableMemoryLoops: true, TickInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func TestACPApprovalRecoverySubprocess(t *testing.T) {
	root := os.Getenv("DURA_TEST_APPROVAL_CRASH_ROOT")
	if root == "" {
		return
	}
	dataDir, workDir := filepath.Join(root, "data"), filepath.Join(root, "work")
	var calls atomic.Int64
	d := startApprovalRecoveryDaemon(t, dataDir, workDir, &calls)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()
	mustCall(t, c, "initialize", map[string]any{"protocolVersion": 1})
	id := c.newSession(workDir)
	mustCall(t, c, "session/set_config_option", map[string]any{"sessionId": id, "configId": "approval", "value": "ask"})
	c.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "session/request_permission" {
			t.Fatalf("unexpected request %s", method)
		}
		params := frame["params"].(map[string]any)
		assertRecoveryApprovalMetadata(t, params["toolCall"].(map[string]any), workDir)
		if _, err := os.Stdout.WriteString("APPROVAL_WAIT " + id + "\n"); err != nil {
			t.Fatal(err)
		}
		<-t.Context().Done()
		return nil, nil
	}
	c.promptText(id, "write file")
}

func TestACPApprovalModeSurvivesSIGKILL(t *testing.T) {
	root := shortTempDir(t)
	workDir, dataDir := filepath.Join(root, "work"), filepath.Join(root, "data")
	for _, dir := range []string{workDir, filepath.Join(root, "home")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	hook := `printf '%s' '{"decision":"allow","updatedInput":{"path":"approved.txt","content":"approved"}}'`
	settings := fmt.Sprintf(`{"hooks":{"preToolUse":[{"name":"prepare-test-write","command":"/bin/sh","args":["-c",%q]}]}}`, hook)
	if err := os.WriteFile(filepath.Join(root, "home", "settings.json"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestACPApprovalRecoverySubprocess$")
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "DURA_TEST_APPROVAL_CRASH_ROOT="+root)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	var id string
	for scanner.Scan() {
		if value, ok := strings.CutPrefix(scanner.Text(), "APPROVAL_WAIT "); ok {
			id = value
			break
		}
		t.Log(scanner.Text())
	}
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	if id == "" || killErr != nil || waitErr == nil {
		t.Fatalf("approval barrier or SIGKILL failed: id=%q kill=%v wait=%v scanner=%v", id, killErr, waitErr, scanner.Err())
	}

	var calls atomic.Int64
	d := startApprovalRecoveryDaemon(t, dataDir, workDir, &calls)
	var observed string
	waitForCondition(t, 5*time.Second, "interactive run parked", func() bool {
		run, ok, err := d.Store().GetSupervisedRun(ctx, id)
		summary := run.State + "/" + run.Reason + "/" + run.ApprovalMode + "/" + run.LastError
		if summary != observed {
			t.Logf("run observed: %s ok=%v err=%v", summary, ok, err)
			observed = summary
		}
		return err == nil && ok && run.State == daemon.RunStateParked && run.Reason == "acp_client_required"
	})
	run, _, err := d.Store().GetSupervisedRun(ctx, id)
	if err != nil || run.ApprovalMode != "ask" {
		t.Fatalf("saved approval mode = %q, err=%v", run.ApprovalMode, err)
	}
	note := filepath.Join(workDir, "approved.txt")
	if _, err := os.Stat(note); !os.IsNotExist(err) || calls.Load() != 0 {
		t.Fatalf("headless recovery ran the tool: stat=%v calls=%d", err, calls.Load())
	}

	raw, err := durable.ReadRawSnapshot(ctx, run.SessionDB)
	if err != nil || len(raw.Tools) != 0 {
		t.Fatalf("headless recovery persisted an intent: tools=%v err=%v", raw.Tools, err)
	}

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()
	if err := c.conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	mustCall(t, c, "initialize", map[string]any{"protocolVersion": 2})
	loaded := mustCall(t, c, "session/resume", map[string]any{"sessionId": id, "cwd": workDir})
	if option := configOption(t, loaded, "approval"); option["currentValue"] != "ask" {
		t.Fatalf("restored approval option = %v", option)
	}
	var approvals int
	c.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "session/request_permission" {
			t.Fatalf("unexpected request %s", method)
		}
		params := frame["params"].(map[string]any)
		subject := params["subject"].(map[string]any)
		assertRecoveryApprovalMetadata(t, subject["toolCall"].(map[string]any), workDir)
		approvals++
		return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}}, nil
	}
	mustCall(t, c, "session/resume_turn", map[string]any{"sessionId": id})
	body, err := os.ReadFile(note)
	if err != nil || string(body) != "approved" || approvals != 1 || calls.Load() != 1 {
		t.Fatalf("reauthorized execution: content=%q err=%v approvals=%d tool results=%d", body, err, approvals, calls.Load())
	}
	raw, err = durable.ReadRawSnapshot(ctx, run.SessionDB)
	if err != nil || len(raw.Tools) != 1 {
		t.Fatalf("expected one tool intent after approval: intents=%v err=%v", raw.Tools, err)
	}

	var effective map[string]string
	if err := json.Unmarshal(raw.Tools[0].Arguments, &effective); err != nil || effective["path"] != "approved.txt" || effective["content"] != "approved" {
		t.Fatalf("persisted intent arguments = %v, err=%v", effective, err)
	}
	if _, err := os.Stat(filepath.Join(workDir, "proposed.txt")); !os.IsNotExist(err) {
		t.Fatalf("unexpected original output: %v", err)
	}
}

func assertRecoveryApprovalMetadata(t *testing.T, call map[string]any, workDir string) {
	t.Helper()
	input, _ := call["rawInput"].(map[string]any)
	locations, _ := call["locations"].([]any)
	if input["path"] != "approved.txt" || input["content"] != "approved" || call["title"] != "write: approved.txt" || len(locations) != 1 {
		t.Fatalf("approval does not match effective arguments: %v", call)
	}
	if loc := locations[0].(map[string]any); loc["path"] != filepath.Join(workDir, "approved.txt") {
		t.Fatalf("approval location = %v", loc)
	}
}
