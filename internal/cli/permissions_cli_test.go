package cli

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
)

func TestCLIStandardSandboxFlagsAndCrossModeToolFiltering(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	home := t.TempDir()

	// 1. Parse --sandbox, --sandbox-backend, --network-access and reject conflict with --exec-mode.
	opts, err := parseOptions([]string{"--sandbox", "workspace-write", "--sandbox-backend", "os", "--network-access"}, io.Discard)
	if err != nil {
		t.Fatalf("parseOptions standard flags: %v", err)
	}
	if opts.sandboxMode != "workspace-write" || opts.sandboxBackend != "os" || !opts.networkAccess || !opts.networkAccessExplicit {
		t.Fatalf("unexpected parsed options: %+v", opts)
	}
	if _, err := parseOptions([]string{"--sandbox", "workspace-write", "--exec-mode", "host"}, io.Discard); err == nil {
		t.Fatal("expected combining --sandbox and --exec-mode to fail")
	}

	// 2. --tools / --exclude-tools / --no-builtin-tools apply consistently across read-only and workspace-write.
	res := &resources.Resources{CWD: cwd, Home: home, Settings: map[string]json.RawMessage{}}

	// read-only with --tools read,write,bash -> strictly intersected to [read] (never escalates!).
	roOpts, err := parseOptions([]string{"--sandbox", "read-only", "--tools", "read,write,bash", "--offline"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	roHost := &toolHost{cwd: cwd, home: home, options: roOpts, stderr: io.Discard}
	defer roHost.close()
	if err := roHost.initRuntimeFromSettings(ctx, res, nil); err != nil {
		t.Fatalf("initRuntimeFromSettings ro: %v", err)
	}
	roTools, err := roHost.buildModeTools(ctx, res, nil)
	if err != nil {
		t.Fatalf("buildModeTools ro: %v", err)
	}
	var roNames []string
	for _, tl := range roTools {
		roNames = append(roNames, tl.Spec().Name)
	}
	if !slices.Contains(roNames, "read") {
		t.Fatalf("read-only missing read: %v", roNames)
	}
	for _, forbid := range []string{"write", "bash", "grep", "find", "ls"} {
		if slices.Contains(roNames, forbid) {
			t.Fatalf("read-only with --tools read,write,bash must not expose %q: %v", forbid, roNames)
		}
	}

	// workspace-write with --exclude-tools bash -> excludes bash and propagates networkAccess=true.
	var capturedNet bool
	wwOpts, err := parseOptions([]string{"--sandbox", "workspace-write", "--network-access", "--exclude-tools", "bash", "--offline"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	wwHost := &toolHost{
		cwd:     cwd,
		home:    home,
		options: wwOpts,
		stderr:  io.Discard,
		sandboxRunnerFactory: func(_ execMode, p codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			capturedNet = p.AllowNetwork
			return &cliTestRunner{kind: "fake-os"}, nil
		},
	}
	defer wwHost.close()
	if err := wwHost.initRuntimeFromSettings(ctx, res, nil); err != nil {
		t.Fatalf("initRuntimeFromSettings ww: %v", err)
	}
	wwTools, err := wwHost.buildModeTools(ctx, res, nil)
	if err != nil {
		t.Fatalf("buildModeTools ww: %v", err)
	}
	if !capturedNet {
		t.Fatal("expected --network-access to propagate AllowNetwork=true to workspace-write policy")
	}
	for _, tl := range wwTools {
		if tl.Spec().Name == "bash" {
			t.Fatal("--exclude-tools bash did not exclude bash in workspace-write mode")
		}
	}

	// --no-builtin-tools in workspace-write exposes 0 built-in coding tools (still keeps subagents if enabled).
	nbOpts, err := parseOptions([]string{"--sandbox", "workspace-write", "--no-builtin-tools", "--offline"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	nbHost := &toolHost{
		cwd:     cwd,
		home:    home,
		options: nbOpts,
		stderr:  io.Discard,
		sandboxRunnerFactory: func(_ execMode, _ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &cliTestRunner{kind: "fake-os"}, nil
		},
	}
	defer nbHost.close()
	if err := nbHost.initRuntimeFromSettings(ctx, res, nil); err != nil {
		t.Fatalf("initRuntimeFromSettings nb: %v", err)
	}
	nbTools, err := nbHost.buildModeTools(ctx, res, nil)
	if err != nil {
		t.Fatalf("buildModeTools nb: %v", err)
	}
	for _, tl := range nbTools {
		switch tl.Spec().Name {
		case "read", "write", "edit", "bash", "grep", "find", "ls":
			t.Fatalf("--no-builtin-tools leaked builtin %q", tl.Spec().Name)
		}
	}
}

func TestCLIACPAdditionalDirectoriesAndModeAliases(t *testing.T) {
	ctx := context.Background()
	homeDir := t.TempDir()
	workDir := t.TempDir()
	extraDir := t.TempDir()
	extraFile := filepath.Join(extraDir, "info.txt")
	if err := os.WriteFile(extraFile, []byte("STANDALONE_ACP_EXTRA\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	gopiHome := filepath.Join(homeDir, ".dura")
	if err := os.MkdirAll(gopiHome, 0o700); err != nil {
		t.Fatal(err)
	}
	modelsJSON := `{
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": "http://127.0.0.1:1/v1",
      "apiKey": "test-key",
      "models": [{"id": "mock-model", "name": "Mock Model", "contextWindow": 64000}]
    }
  }
}`
	if err := os.WriteFile(provider.ModelConfigPath(gopiHome), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	opts, err := parseOptions([]string{"--model", "local/mock-model", "--offline"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	backend := &cliACPBackend{
		home:       gopiHome,
		defaultCWD: workDir,
		baseOpts:   opts,
		stderr:     io.Discard,
	}
	handle, err := backend.CreateSession(ctx, acp.CreateSessionRequest{
		CWD:                   workDir,
		AdditionalDirectories: []string{extraDir},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer handle.Close()

	// Default mode is workspace-write; extraDir is readable and NOT writable.
	snap := handle.Snapshot()
	if snap.Modes == nil || snap.Modes.CurrentModeID != "workspace-write" {
		t.Fatalf("initial CurrentModeID = %+v, want workspace-write", snap.Modes)
	}
	sess := handle.(*cliACPSession)
	data, err := sess.host.runtime.sandboxBackend.ReadFile(ctx, extraFile)
	if err != nil || !strings.Contains(string(data), "STANDALONE_ACP_EXTRA") {
		t.Fatalf("expected additionalDirectory read to succeed: data=%q err=%v", data, err)
	}
	if err := sess.host.runtime.sandboxBackend.WriteFile(ctx, extraFile, []byte("nope")); err == nil {
		t.Fatal("expected additionalDirectory write to fail")
	}

	// SetMode accepts standard modes AND legacy aliases (readonly -> read-only, host -> danger-full-access).
	snapRO, err := handle.SetMode(ctx, "readonly")
	if err != nil {
		t.Fatalf("SetMode(readonly): %v", err)
	}
	if snapRO.Modes.CurrentModeID != "read-only" {
		t.Fatalf("CurrentModeID after SetMode(readonly) = %q, want read-only", snapRO.Modes.CurrentModeID)
	}
	snapDFA, err := handle.SetMode(ctx, "host")
	if err != nil {
		t.Fatalf("SetMode(host): %v", err)
	}
	if snapDFA.Modes.CurrentModeID != "danger-full-access" {
		t.Fatalf("CurrentModeID after SetMode(host) = %q, want danger-full-access", snapDFA.Modes.CurrentModeID)
	}
	snapWW, err := handle.SetMode(ctx, "workspace-write")
	if err != nil {
		t.Fatalf("SetMode(workspace-write): %v", err)
	}
	if snapWW.Modes.CurrentModeID != "workspace-write" {
		t.Fatalf("CurrentModeID after SetMode(workspace-write) = %q, want workspace-write", snapWW.Modes.CurrentModeID)
	}
}
