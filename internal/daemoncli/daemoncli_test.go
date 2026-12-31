package daemoncli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/duraenv"
	"github.com/tsukisic/dura/memory"
)

func TestParseRunFlagsNoMemory(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseRunFlags(nil, &stderr)
	if err != nil {
		t.Fatalf("parse default: %v", err)
	}
	if opts.noMemory {
		t.Fatal("no-memory should default to false")
	}
	opts, err = parseRunFlags([]string{"--no-memory"}, &stderr)
	if err != nil {
		t.Fatalf("parse --no-memory: %v", err)
	}
	if !opts.noMemory {
		t.Fatal("--no-memory did not bind to true")
	}
	opts, err = parseRunFlags([]string{"--no-memory=false"}, &stderr)
	if err != nil {
		t.Fatalf("parse --no-memory=false: %v", err)
	}
	if opts.noMemory {
		t.Fatal("--no-memory=false did not bind to false")
	}
}

func TestRunDaemonNoMemoryFlagDisablesMemorySocket(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dura-dcli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(root, "mem"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- RunDaemon(ctx, []string{"--no-memory", "--data-dir", dataDir, "--tick", "20ms"}, &stdout, &stderr)
	}()

	deadline := time.Now().Add(5 * time.Second)
	var status daemon.StatusResponse
	for {
		status, err = daemon.FetchStatus(ctx, dataDir)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("durad did not start: %v (stderr=%s)", err, stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status.MemorySocket != "" || status.WriterLockHeld {
		t.Fatalf("status with --no-memory = %+v", status)
	}
	if _, err := os.Stat(daemon.DefaultMemorySocketPath(dataDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory.sock should be absent with --no-memory, stat err=%v", err)
	}
	if lock, err := memory.AcquireWriterLock(dataDir); err != nil {
		t.Fatalf("writer lock should be free with --no-memory: %v", err)
	} else if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunDaemon returned %v (stderr=%s)", err, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunDaemon did not stop after context cancel")
	}
	if !bytes.Contains(stdout.Bytes(), []byte("memory disabled")) {
		t.Fatalf("startup log did not report disabled memory: %q", stdout.String())
	}
}

func TestRunVersionShortFlagAndRejectExtraPositionalArgs(t *testing.T) {
	var out, stderr bytes.Buffer
	if err := Run(t.Context(), []string{"-v"}, &out, &stderr); err != nil {
		t.Fatalf("durad -v: %v", err)
	}
	if got, want := out.String(), "durad "+duraenv.BuildVersion()+"\n"; got != want {
		t.Fatalf("durad -v output = %q, want %q", got, want)
	}
	for _, args := range [][]string{
		{"--data-dir", "/tmp/x", "status"},
		{"run", "extra"},
	} {
		out.Reset()
		stderr.Reset()
		err := Run(t.Context(), args, &out, &stderr)
		if err == nil || !strings.Contains(err.Error(), "durad <subcommand> [flags]") {
			t.Fatalf("durad %v error = %v, want usage error containing durad <subcommand> [flags]", args, err)
		}
		if out.Len() != 0 {
			t.Fatalf("durad %v wrote stdout %q before rejecting extra arguments", args, out.String())
		}
	}
}

func TestParseRunFlagsGatewayAndInterruptedPolicy(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseRunFlags(nil, &stderr)
	if err != nil {
		t.Fatalf("parse defaults: %v", err)
	}
	if opts.listenAddr != "" || opts.gatewayToken != "" || opts.allowRemote || opts.interruptedPolicy != "" {
		t.Fatalf("unexpected defaults: %+v", opts)
	}

	const sampleToken = "dummy-value"
	opts, err = parseRunFlags([]string{
		"--listen", "127.0.0.1:8787",
		"--gateway-token", sampleToken,
		"--allow-remote",
		"--interrupted-policy", "auto-continue",
	}, &stderr)
	if err != nil {
		t.Fatalf("parse explicit flags: %v", err)
	}
	if opts.listenAddr != "127.0.0.1:8787" || opts.gatewayToken != sampleToken || !opts.allowRemote || opts.interruptedPolicy != string(daemon.InterruptedPolicyAutoContinue) {
		t.Fatalf("parsed opts = %+v", opts)
	}

	opts, err = parseRunFlags([]string{"--interrupted-policy", "fail-closed"}, &stderr)
	if err != nil {
		t.Fatalf("parse fail-closed: %v", err)
	}
	if opts.interruptedPolicy != string(daemon.InterruptedPolicyFailClosed) {
		t.Fatalf("interruptedPolicy = %q, want fail-closed", opts.interruptedPolicy)
	}

	if _, err := parseRunFlags([]string{"--interrupted-policy", "invalid-mode"}, &stderr); err == nil {
		t.Fatal("expected invalid --interrupted-policy to be rejected")
	}
}

func TestRunDaemonGatewayAndInterruptedPolicyE2E(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dura-dcli-gw-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	homeDir := filepath.Join(root, "home")
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_HOME", filepath.Join(homeDir, ".dura"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(root, "mem"))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- RunDaemon(ctx, []string{
			"--listen", "127.0.0.1:0",
			"--no-memory",
			"--interrupted-policy", "auto-continue",
			"--data-dir", dataDir,
			"--tick", "20ms",
		}, &stdout, &stderr)
	}()

	deadline := time.Now().Add(5 * time.Second)
	var status daemon.StatusResponse
	for {
		status, err = daemon.FetchStatus(ctx, dataDir)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("durad did not start: %v (stderr=%s)", err, stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	if status.GatewayAddr == "" {
		t.Fatalf("expected non-empty gatewayAddr in status: %+v", status)
	}
	if status.InterruptedPolicy != daemon.InterruptedPolicyAutoContinue {
		t.Fatalf("status.InterruptedPolicy = %q, want auto-continue", status.InterruptedPolicy)
	}

	tokPath := daemon.DefaultGatewayTokenPath(dataDir)
	tokBytes, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatalf("read auto-generated gateway token file %s: %v", tokPath, err)
	}
	tokenVal := strings.TrimSpace(string(tokBytes))
	if tokenVal == "" {
		t.Fatal("auto-generated gateway token file is empty")
	}

	var statusOut, statusErr bytes.Buffer
	if err := Run(ctx, []string{"status", "--data-dir", dataDir}, &statusOut, &statusErr); err != nil {
		t.Fatalf("durad status: %v (stderr=%s)", err, statusErr.String())
	}
	stText := statusOut.String()
	for _, want := range []string{"gateway:", status.GatewayAddr, "loops=0"} {
		if !strings.Contains(stText, want) {
			t.Fatalf("durad status text missing %q:\n%s", want, stText)
		}
	}
	if strings.Contains(stText, tokenVal) {
		t.Fatalf("gateway token leaked in durad status output:\n%s", stText)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunDaemon returned %v (stderr=%s)", err, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunDaemon did not stop after context cancel")
	}

	startText := stdout.String()
	if !strings.Contains(startText, "gateway=http://"+status.GatewayAddr) || !strings.Contains(startText, tokPath) {
		t.Fatalf("startup output missing gateway addr or token path:\n%s", startText)
	}
	if strings.Contains(startText, tokenVal) {
		t.Fatalf("gateway token value leaked in startup output:\n%s", startText)
	}
}

func TestDaemonStatusHumanAndJSONWithLoopsAndInterruptedTools(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dura-dcli-st-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_HOME", filepath.Join(homeDir, ".dura"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(root, "mem"))

	ctx := t.Context()
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		HomeDir:            filepath.Join(homeDir, ".dura"),
		DefaultCWD:         workDir,
		DisableMemoryLoops: true,
		TickInterval:       time.Hour,
		GatewayAddr:        "127.0.0.1:0",
		TestHooks: daemon.TestHooks{
			DisableAutoLoopTick: true,
		},
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})

	if _, err := d.CreateLoop(ctx, daemon.DurableLoop{
		TriggerKind: daemon.LoopTriggerImmediate,
		Scope:       daemon.LoopScopeSameSession,
		CWD:         workDir,
		Prompt:      "monitor build health",
		MaxRuns:     5,
	}); err != nil {
		t.Fatalf("CreateLoop: %v", err)
	}

	shortOut := "step 1 ok\nstep 2 interrupted\n"
	longUTF8 := "头部日志开始\n" + strings.Repeat("中文输出内容段落，用于验证安全折叠。\n", 40) + "尾部日志结束"
	if len(longUTF8) <= 1024 {
		t.Fatalf("expected longUTF8 > 1 KiB, got %d bytes", len(longUTF8))
	}

	interruptedDB := filepath.Join(workDir, "sess-interrupted.sqlite")
	if err := d.Store().UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID: "sess-interrupted",
		SessionDB: interruptedDB,
		CWD:       workDir,
		Source:    "acp",
		State:     daemon.RunStateIdle,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Store().TransitionNeedsAttention(
		ctx,
		"sess-interrupted",
		"replay_unsafe_interrupted",
		"unacknowledged interrupted tools",
		daemon.InterruptedToolSummary{
			IntentID:      "intent-short",
			ToolName:      "bash",
			Command:       "make build",
			PartialOutput: shortOut,
			Status:        "interrupted",
		},
		daemon.InterruptedToolSummary{
			IntentID:       "intent-long",
			ConversationID: "sub-1",
			ToolName:       "bash",
			Command:        "go test ./...",
			PartialOutput:  longUTF8,
			Status:         "intent",
		},
	); err != nil {
		t.Fatal(err)
	}

	frozenDB := filepath.Join(workDir, "sess-frozen.sqlite")
	if err := d.Store().UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID: "sess-frozen",
		SessionDB: frozenDB,
		CWD:       workDir,
		Source:    "acp",
		State:     daemon.RunStateIdle,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.Store().TransitionNeedsAttention(ctx, "sess-frozen", "journal_frozen", "checksum mismatch"); err != nil {
		t.Fatal(err)
	}

	var textOut, textErr bytes.Buffer
	if err := Run(ctx, []string{"status", "--data-dir", dataDir}, &textOut, &textErr); err != nil {
		t.Fatalf("durad status text: %v (stderr=%s)", err, textErr.String())
	}
	rendered := textOut.String()
	if !utf8.ValidString(rendered) {
		t.Fatal("rendered durad status contains invalid UTF-8")
	}
	for _, want := range []string{
		"gateway:      " + d.GatewayAddr(),
		"loops=1",
		"needs_attention:",
		"session=sess-interrupted",
		"session_db: " + interruptedDB,
		"reason=replay_unsafe_interrupted",
		"incidentSeq=1",
		"last_error: unacknowledged interrupted tools",
		"intentId=intent-short",
		"command: make build",
		"step 1 ok",
		"step 2 interrupted",
		"intentId=intent-long",
		"conversationId=sub-1",
		"command: go test ./...",
		"folded; use --json for full output",
		"... [folded] ...",
		"头部日志开始",
		"尾部日志结束",
		"durad approve " + interruptedDB + " --action ack-interrupted",
		"durad approve " + frozenDB + " --action unfreeze",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("durad status text missing %q:\n%s", want, rendered)
		}
	}
	if strings.Contains(rendered, longUTF8) {
		t.Fatalf("long partial output should be folded in text output")
	}
	if tok := d.GatewayToken(); tok != "" && strings.Contains(rendered, tok) {
		t.Fatal("gateway token leaked in durad status text")
	}

	var jsonOut, jsonErr bytes.Buffer
	if err := Run(ctx, []string{"status", "--json", "--data-dir", dataDir}, &jsonOut, &jsonErr); err != nil {
		t.Fatalf("durad status --json: %v (stderr=%s)", err, jsonErr.String())
	}
	if tok := d.GatewayToken(); tok != "" && strings.Contains(jsonOut.String(), tok) {
		t.Fatal("gateway token leaked in durad status --json")
	}
	var parsed daemon.StatusResponse
	if err := json.Unmarshal(jsonOut.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal status JSON: %v", err)
	}
	if parsed.LoopsCount != 1 || parsed.GatewayAddr != d.GatewayAddr() {
		t.Fatalf("JSON status loops=%d gateway=%q, want 1 / %q", parsed.LoopsCount, parsed.GatewayAddr, d.GatewayAddr())
	}
	var sawFullLong bool
	for _, r := range parsed.SupervisedRuns {
		if r.SessionID == "sess-interrupted" {
			for _, tool := range r.InterruptedTools {
				if tool.IntentID == "intent-long" && tool.PartialOutput == longUTF8 {
					sawFullLong = true
				}
			}
		}
	}
	if !sawFullLong {
		t.Fatalf("JSON status did not preserve full unfolded partialOutput: %+v", parsed.SupervisedRuns)
	}
}
