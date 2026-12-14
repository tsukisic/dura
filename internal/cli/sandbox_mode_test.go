package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/workspace"
)

type cliTestRunner struct {
	kind   string
	closed atomic.Int32
}

func (r *cliTestRunner) Kind() string { return r.kind }
func (r *cliTestRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{Output: "ok-" + r.kind, ExitCode: 0}, nil
}
func (r *cliTestRunner) Close() error {
	r.closed.Add(1)
	return nil
}

type blockingTestProvider struct {
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p blockingTestProvider) Stream(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p.fn(ctx, req)
}

func TestRetiredSandboxEnvironment(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DURA_SANDBOX_IMAGE", "alpine")
	if _, err := parseOptions(nil, io.Discard); err == nil {
		t.Fatal("dura accepted DURA_SANDBOX_IMAGE")
	}
	if err := daemonRunCommand(t.Context(), nil, io.Discard, io.Discard); err == nil {
		t.Fatal("durad accepted DURA_SANDBOX_IMAGE")
	}
}

func TestSandboxModeAndACPModes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, args := range [][]string{
		{"--sandbox-backend", "docker"},
		{"--sandbox-image", "alpine"},
		{"--sandbox", "container"},
		{"--sandbox", "docker"},
	} {
		if _, err := parseOptions(args, io.Discard); err == nil {
			t.Fatalf("parseOptions(%v) accepted a retired sandbox option", args)
		}
	}

	for _, tc := range []struct {
		raw  string
		want policy.SandboxMode
	}{
		{"workspace-write", policy.SandboxWorkspaceWrite},
		{"read-only", policy.SandboxReadOnly},
		{"danger-full-access", policy.SandboxDangerFullAccess},
	} {
		got, err := policy.ParseSandboxMode(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("ParseSandboxMode(%q) = %q, %v; want %q", tc.raw, got, err, tc.want)
		}
		if !isSandboxModeArg(tc.raw) {
			t.Fatalf("isSandboxModeArg(%q) = false, want true", tc.raw)
		}
	}
	for _, retired := range []string{"host", "readonly", "ro", "sandbox", "container"} {
		if isSandboxModeArg(retired) {
			t.Fatalf("isSandboxModeArg(%q) = true, want false for retired legacy alias", retired)
		}
	}

	// ACP Snapshot (via durad) exposes the 3 standard modes in BOTH AvailableModes and ConfigOptions["mode"].
	ctx := context.Background()
	root := shortCLITempDir(t)
	cwd := filepath.Join(root, "work")
	if err := os.MkdirAll(cwd, 0o700); err != nil {
		t.Fatal(err)
	}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        filepath.Join(root, "data"),
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     cwd,
		Model:          "mock/model",
		SessionFactory: daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: simpleTestProvider{}, Model: "mock/model"}),
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	acpSess, err := d.Registry().NewConnBackend().CreateSession(ctx, acp.CreateSessionRequest{CWD: cwd})
	if err != nil {
		t.Fatal(err)
	}
	defer acpSess.Close()
	snap := acpSess.Snapshot()
	if snap.Modes == nil || snap.Modes.CurrentModeID != "workspace-write" {
		t.Fatalf("unexpected ACP modes state: %+v", snap.Modes)
	}
	var availIDs []string
	for _, am := range snap.Modes.AvailableModes {
		availIDs = append(availIDs, am.ID)
	}
	for _, want := range []string{"workspace-write", "read-only", "danger-full-access"} {
		if !slices.Contains(availIDs, want) {
			t.Fatalf("ACP AvailableModes missing %q: %v", want, availIDs)
		}
	}
	var cfgModeVals []string
	for _, opt := range snap.ConfigOptions {
		if opt.ID == "mode" {
			for _, o := range opt.Options {
				cfgModeVals = append(cfgModeVals, o.Value)
			}
		}
	}
	for _, want := range []string{"workspace-write", "read-only", "danger-full-access"} {
		if !slices.Contains(cfgModeVals, want) {
			t.Fatalf("ACP ConfigOptions[mode] missing %q: %v", want, cfgModeVals)
		}
	}
}

func TestSwitchExecModeTurnAdmissionMutexActiveParkedCandidateFailAndIdle(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	canonCWD, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	dbPath := filepath.Join(home, "sessions", "test-sess.sqlite")
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatal(err)
	}

	inFlightCh := make(chan struct{})
	releaseTurnCh := make(chan struct{})
	var closeInFlight sync.Once
	var modeCall atomic.Int32

	prov := blockingTestProvider{
		fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
			n := modeCall.Add(1)
			if n == 1 {
				// Active turn: block until test asserts switchExecMode rejects immediately.
				closeInFlight.Do(func() { close(inFlightCh) })
				<-releaseTurnCh
				return agent.Reply{
					StopReason: "stop",
					Content:    []agent.Block{{Type: "text", Text: "turn1-done"}},
				}, nil
			}
			// Turn 2: call park_me tool so session parks!
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "park-call-1",
					Name:      "park_me",
					Arguments: json.RawMessage(`{}`),
				}},
			}, nil
		},
	}

	parkTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "park_me",
			Description: "parks generation",
			Parameters:  json.RawMessage(`{"type":"object","properties":{}}`),
		},
		Replay:  durable.ReplaySafe,
		Version: "1/park_me",
		Run: func(_ context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`{"waiting":true}`),
					Signals:    []string{"never-arrives"},
				},
			}, nil
		},
	}

	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	routes := newModelRoutes(reg)

	ws, err := workspace.Open(ctx, dbPath, "durable", sdk.Config{
		CWD:      canonCWD,
		Provider: prov,
		Model:    "mock/model",
		Tools:    []agent.Tool{parkTool},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	sandboxRunner := &cliTestRunner{kind: "sbx-1"}
	candidate1 := &cliTestRunner{kind: "sbx-cand-1"}
	var failCandidate atomic.Bool
	var runnerCalls atomic.Int32

	commands := &commandSet{session: ws, routes: routes, dir: filepath.Dir(dbPath), launchCWD: canonCWD}
	host := &toolHost{
		cwd:      canonCWD,
		home:     home,
		options:  options{offline: true, sandboxMode: "workspace-write"},
		stderr:   io.Discard,
		target:   ws,
		commands: commands,
		sandboxRunnerFactory: func(_ policy.EffectivePolicy, sbPolicy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			// Verify session storage DB is in ProtectedPaths!
			canonDB, _ := filepath.EvalSymlinks(filepath.Dir(dbPath))
			wantDB := filepath.Join(canonDB, filepath.Base(dbPath))
			if !slices.Contains(sbPolicy.ProtectedPaths, wantDB) {
				t.Errorf("ProtectedPaths missing session DB %q: %v", wantDB, sbPolicy.ProtectedPaths)
			}
			if failCandidate.Load() {
				return nil, errors.New("candidate image unavailable")
			}
			if runnerCalls.Add(1) == 1 {
				return sandboxRunner, nil
			}
			return candidate1, nil
		},
	}
	defer host.close()
	commands.host = host
	res := &resources.Resources{CWD: canonCWD, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}
	if host.currentSandboxMode() != policy.SandboxWorkspaceWrite {
		t.Fatalf("initial mode = %q, want workspace-write", host.currentSandboxMode())
	}

	// Re-install our custom provider + parkTool on ws for deterministic turn control,
	// while keeping host's sandboxBackend intact.
	if _, err := ws.SetExecution(prov, "", []agent.Tool{parkTool}); err != nil {
		t.Fatal(err)
	}

	// 1. Candidate build failure has ZERO side effects (old runner NOT closed, mode stays workspace-write).
	failCandidate.Store(true)
	if _, err := host.switchPolicyMode(ctx, string(policy.SandboxWorkspaceWrite)); err == nil {
		t.Fatal("expected candidate build failure to return error")
	}
	if host.currentSandboxMode() != policy.SandboxWorkspaceWrite {
		t.Fatalf("mode changed after candidate failure: %q", host.currentSandboxMode())
	}
	if sandboxRunner.closed.Load() != 0 {
		t.Fatalf("old sandbox runner was closed on candidate failure!")
	}
	if resCmd, cmdErr := host.runtime.sandboxBackend.RunCommand(ctx, "echo ok", time.Second, nil); cmdErr != nil || resCmd.Output != "ok-sbx-1" {
		t.Fatalf("old sandbox backend unusable after candidate failure: res=%+v err=%v", resCmd, cmdErr)
	}
	failCandidate.Store(false)

	// 2. Active turn running: switchPolicyMode MUST reject immediately without blocking on drained!
	turnDone := make(chan error, 1)
	go func() {
		turnDone <- ws.Prompt(ctx, "blocking turn")
	}()
	<-inFlightCh

	start := time.Now()
	_, activeErr := host.switchPolicyMode(ctx, string(policy.SandboxWorkspaceWrite))
	elapsed := time.Since(start)
	if !errors.Is(activeErr, sdk.ErrBusy) {
		t.Fatalf("active turn switchPolicyMode = %v, want sdk.ErrBusy", activeErr)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("switchPolicyMode blocked during active turn (%v), must reject immediately!", elapsed)
	}
	if host.currentSandboxMode() != policy.SandboxWorkspaceWrite || sandboxRunner.closed.Load() != 0 {
		t.Fatalf("active turn rejection mutated runtime: mode=%q closed=%d", host.currentSandboxMode(), sandboxRunner.closed.Load())
	}
	if candidate1.closed.Load() != 1 {
		t.Fatalf("rejected candidate runner was not cleaned up: closed=%d", candidate1.closed.Load())
	}

	close(releaseTurnCh)
	if err := <-turnDone; err != nil {
		t.Fatalf("active turn finished with err: %v", err)
	}

	// 3. Parked turn: start turn 2 which parks on park_me -> switchPolicyMode MUST reject immediately!
	parkErr := ws.Prompt(ctx, "park turn")
	if !errors.Is(parkErr, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked, got %v", parkErr)
	}
	candidate2 := &cliTestRunner{kind: "sbx-cand-2"}
	host.sandboxRunnerFactory = func(_ policy.EffectivePolicy, _ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
		return candidate2, nil
	}
	start = time.Now()
	_, parkedSwitchErr := host.switchPolicyMode(ctx, string(policy.SandboxWorkspaceWrite))
	elapsed = time.Since(start)
	if !errors.Is(parkedSwitchErr, sdk.ErrBusy) {
		t.Fatalf("parked turn switchPolicyMode = %v, want sdk.ErrBusy", parkedSwitchErr)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("switchPolicyMode blocked on parked generation (%v), must reject immediately!", elapsed)
	}
	if candidate2.closed.Load() != 1 {
		t.Fatalf("rejected parked-turn candidate was not cleaned up: closed=%d", candidate2.closed.Load())
	}

	// Abort parked generation so session returns to idle.
	st, err := ws.SessionStatus(ctx)
	if err != nil {
		t.Fatalf("SessionStatus: %v", err)
	}
	if err := ws.AbortPending(ctx, st.SelectionID, st.GenerationID); err != nil {
		t.Fatalf("AbortPending: %v", err)
	}

	// 4. Idle switch workspace-write -> read-only closes old sandboxRunner cleanly, then -> workspace-write activates candidate3!
	out, err := host.switchPolicyMode(ctx, string(policy.SandboxReadOnly))
	if err != nil || out != "mode=read-only" {
		t.Fatalf("idle switchPolicyMode(read-only) = %q, %v", out, err)
	}
	if host.currentSandboxMode() != policy.SandboxReadOnly {
		t.Fatalf("mode = %q, want read-only", host.currentSandboxMode())
	}
	if sandboxRunner.closed.Load() != 1 {
		t.Fatalf("old sandboxRunner was not closed on idle mode switch: closed=%d", sandboxRunner.closed.Load())
	}

	candidate3 := &cliTestRunner{kind: "sbx-cand-3"}
	host.sandboxRunnerFactory = func(_ policy.EffectivePolicy, _ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
		return candidate3, nil
	}
	out, err = host.switchPolicyMode(ctx, string(policy.SandboxWorkspaceWrite))
	if err != nil || out != "mode=workspace-write" {
		t.Fatalf("idle switchPolicyMode(workspace-write) = %q, %v", out, err)
	}
	if host.currentSandboxMode() != policy.SandboxWorkspaceWrite {
		t.Fatalf("mode = %q, want workspace-write", host.currentSandboxMode())
	}
	if candidate3.closed.Load() != 0 {
		t.Fatalf("active candidate3 should stay open: closed=%d", candidate3.closed.Load())
	}
}

func TestCLISymlinkSessionProtectsCanonicalSidecars(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	cwd := t.TempDir()
	canonCWD, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		t.Fatal(err)
	}
	realDB := filepath.Join(canonCWD, "real.sqlite")
	if err := os.WriteFile(realDB, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	aliasDB := filepath.Join(canonCWD, "alias.sqlite")
	if err := os.Symlink(realDB, aliasDB); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	prov := blockingTestProvider{
		fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
			return agent.Reply{StopReason: "stop"}, nil
		},
	}
	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	routes := newModelRoutes(reg)

	ws, err := workspace.Open(ctx, aliasDB, "durable", sdk.Config{
		CWD: canonCWD, Provider: prov, Model: "mock/model",
	})
	if err != nil {
		t.Fatalf("workspace.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := ws.Close(); err != nil {
			t.Errorf("close workspace: %v", err)
		}
	})

	commands := &commandSet{session: ws, routes: routes, dir: canonCWD, launchCWD: canonCWD}
	host := &toolHost{
		cwd:      canonCWD,
		home:     home,
		options:  options{offline: true, sandboxMode: string(policy.SandboxWorkspaceWrite)},
		stderr:   io.Discard,
		target:   ws,
		commands: commands,
		sandboxRunnerFactory: func(_ policy.EffectivePolicy, _ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &cliTestRunner{kind: "os-test"}, nil
		},
	}
	t.Cleanup(func() { host.close() })
	commands.host = host

	res := &resources.Resources{CWD: canonCWD, Settings: map[string]json.RawMessage{}}
	if err := host.installExecution(ctx, res, routes, trustAllowed, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	assertSidecarsProtected := func(stage string) {
		t.Helper()
		backend := host.runtime.sandboxBackend
		if backend == nil {
			t.Fatalf("%s: expected active RestrictedHostBackend", stage)
		}
		tools, err := codingtools.NewWithBackend(backend, []string{"edit"})
		if err != nil {
			t.Fatal(err)
		}
		edit := func(path, content string) error {
			raw, err := json.Marshal(map[string]string{"path": path, "content": content})
			if err != nil {
				return err
			}
			_, err = tools[0].Execute(ctx, raw, nil)
			return err
		}
		for _, rel := range []string{
			"alias.sqlite", "alias.sqlite-wal", "alias.sqlite-shm", "alias.sqlite.dura-owner.lock",
			"real.sqlite", "real.sqlite-wal", "real.sqlite-shm", "real.sqlite.dura-owner.lock",
		} {
			if err := edit(rel, "tamper"); err == nil {
				t.Fatalf("%s: expected edit(%q) to be blocked", stage, rel)
			}
		}
		if err := edit("ok.txt", "ok"); err != nil {
			t.Fatalf("%s: expected normal workspace write to succeed: %v", stage, err)
		}
	}

	assertSidecarsProtected("initial")
	if _, err := host.switchPolicyMode(ctx, string(policy.SandboxReadOnly)); err != nil {
		t.Fatalf("switch to read-only: %v", err)
	}
	if _, err := host.switchPolicyMode(ctx, string(policy.SandboxWorkspaceWrite)); err != nil {
		t.Fatalf("switch back to workspace-write: %v", err)
	}
	assertSidecarsProtected("after-mode-switch")
}
