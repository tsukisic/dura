package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

type goldenToolRecord struct {
	Name        string
	Type        string
	Version     string
	Replay      durable.ReplayPolicy
	Resumable   bool
	Fingerprint string
}

func computeGoldenToolRecord(t *testing.T, tool agent.Tool, realRoot string) goldenToolRecord {
	t.Helper()
	spec := tool.Spec()
	if err := transcript.ValidateToolName(spec.Name); err != nil {
		t.Fatalf("invalid tool name %q: %v", spec.Name, err)
	}
	spec, err := transcript.NormalizeToolSpec(spec)
	if err != nil {
		t.Fatalf("normalize spec %q: %v", spec.Name, err)
	}
	var encoded bytes.Buffer
	if err := json.Compact(&encoded, spec.Parameters); err != nil {
		t.Fatalf("compact params %q: %v", spec.Name, err)
	}
	spec.Parameters = encoded.Bytes()

	policy := durable.ReplayUnsafe
	if replay, ok := tool.(durable.ToolReplayPolicy); ok {
		policy = replay.ReplayPolicy()
	} else if replay, ok := tool.(agent.ReplaySafeTool); ok && replay.ReplaySafe() {
		policy = durable.ReplaySafe
	}
	if policy == durable.ReplayContained {
		spec.ExecutionMode = agent.ToolExecutionSequential
	}
	version := ""
	if versioned, ok := tool.(durablesession.ToolVersion); ok {
		version = versioned.DurableToolVersion()
	}
	normVersion := version
	if realRoot != "" {
		normVersion = strings.ReplaceAll(normVersion, realRoot, "/golden-cwd")
	}
	normVersion = normalizeGoldenPolicyHash(normVersion)
	typeName := fmt.Sprintf("%T", tool)

	var fp [sha256.Size]byte
	resumable := false
	if r, ok := tool.(durabletool.DurableTool); ok {
		resumable = true
		identity, err := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Output  json.RawMessage
		}{spec, typeName, normVersion, r.StructuredOutputSchema()})
		if err != nil {
			t.Fatalf("marshal resumable identity %q: %v", spec.Name, err)
		}
		fp = sha256.Sum256(identity)
	} else {
		description, err := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Replay  durable.ReplayPolicy
		}{spec, typeName, normVersion, policy})
		if err != nil {
			t.Fatalf("marshal tool description %q: %v", spec.Name, err)
		}
		fp = sha256.Sum256(description)
	}
	return goldenToolRecord{
		Name:        spec.Name,
		Type:        typeName,
		Version:     normVersion,
		Replay:      policy,
		Resumable:   resumable,
		Fingerprint: fmt.Sprintf("%x", fp),
	}
}

func normalizeGoldenPolicyHash(version string) string {
	const marker = "2/sandbox-ro/"
	idx := strings.Index(version, marker)
	if idx < 0 {
		return version
	}
	rest := version[idx+len(marker):]
	slash := strings.IndexByte(rest, '/')
	if slash != 16 {
		return version
	}
	for i := range slash {
		c := rest[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return version
		}
	}
	return version[:idx+len(marker)] + "<policy-hash>" + rest[slash:]
}

func assertGoldenTools(t *testing.T, label string, tools []agent.Tool, realRoot string, want []goldenToolRecord) {
	t.Helper()
	if len(tools) != len(want) {
		t.Fatalf("%s: tool count = %d, want %d", label, len(tools), len(want))
	}
	for i, tool := range tools {
		got := computeGoldenToolRecord(t, tool, realRoot)
		if got != want[i] {
			t.Errorf("%s[%d] (%s) mismatch:\n  got:  %+v\n  want: %+v", label, i, got.Name, got, want[i])
		}
	}
}

func TestGoldenToolFingerprintsRunAndExec(t *testing.T) {
	ctx := context.Background()
	cwdDir := t.TempDir()
	canonCWD, err := filepath.EvalSymlinks(cwdDir)
	if err != nil {
		t.Fatal(err)
	}
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_HOME", filepath.Join(homeDir, ".dura"))
	t.Setenv("DURA_DATA_DIR", filepath.Join(homeDir, "data"))

	// 1. Run default codingtools.New(cwd, nil) — 3 default tools
	defaultTools, err := codingtools.New("/golden-cwd", nil)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenTools(t, "run_default_3", defaultTools, "", []goldenToolRecord{
		{Name: "read", Type: "codingtools.tool", Version: "1//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "a6bdd87fb5213e4004a2d4b6f7b794be2d37acf1aed424c33b893e55393db25d"},
		{Name: "edit", Type: "codingtools.tool", Version: "1//golden-cwd", Replay: durable.ReplayUnsafe, Fingerprint: "ddd7f4faf0b4a236e86532ec0f0abafb68f2fa479dc4556ad266717ad7ecedd6"},
		{Name: "bash", Type: "codingtools.tool", Version: "1//golden-cwd", Replay: durable.ReplayUnsafe, Fingerprint: "3f01fd7efbf14a3bfb5a29901b9718279494b447db943a6e99eac08582f301b4"},
	})

	// 2. Direct filejournal.Wrap (locks filejournal.containedTool concrete type & suffix)
	j, err := filejournal.Open(canonCWD, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := codingtools.New(canonCWD, []string{"read", "bash", "edit"})
	if err != nil {
		t.Fatal(err)
	}
	jWrapped := filejournal.Wrap(raw, j)
	if gotType := fmt.Sprintf("%T", jWrapped[2]); gotType != "filejournal.containedFileTool" {
		t.Fatalf("filejournal.Wrap(edit) type = %q, want filejournal.containedFileTool", gotType)
	}

	// 3. Exec host mode (filejournal.Wrap + orchestrate.WrapParentTools + treeMgr.Tools)
	pool := orchestrate.NewPool(orchestrate.PoolConfig{
		MaxConcurrency: 4,
		AllowedMode:    codingtools.ModeExecute,
	})
	treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:              pool,
		WorkDir:           canonCWD,
		ParentSandboxMode: string(policy.SandboxDangerFullAccess),
		MaxDepth:          1,
	})
	host := &toolHost{
		cwd:     canonCWD,
		home:    homeDir,
		options: options{offline: true, subagents: true},
		treeMgr: treeMgr,
		runtime: &modeRuntime{
			effPolicy: &policy.EffectivePolicy{
				Version:     policy.PolicySnapshotVersion,
				SandboxMode: policy.SandboxDangerFullAccess,
			},
			subagents: true,
			pool:      pool,
			treeMgr:   treeMgr,
		},
		runtimeInitialized: true,
	}
	defer func() { _ = host.close() }()
	res := &resources.Resources{CWD: canonCWD}

	hostTools, err := host.buildModeTools(ctx, res, nil)
	if err != nil {
		t.Fatal(err)
	}
	gotHostNames := make([]string, len(hostTools))
	for i, tl := range hostTools {
		gotHostNames[i] = tl.Spec().Name
	}
	wantHostNames := []string{
		"read", "edit", "bash", "update_plan",
		"spawn_subagent", "send_subagent", "wait_subagents", "inspect_subagent", "cancel_subagent",
	}
	if strings.Join(gotHostNames, ",") != strings.Join(wantHostNames, ",") {
		t.Fatalf("exec_host tool names = %v, want %v", gotHostNames, wantHostNames)
	}
	assertGoldenTools(t, "exec_host", hostTools, canonCWD, []goldenToolRecord{
		{Name: "read", Type: "codingtools.tool", Version: "1//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "a6bdd87fb5213e4004a2d4b6f7b794be2d37acf1aed424c33b893e55393db25d"},
		{Name: "edit", Type: "*orchestrate.leasedParentTool", Version: "1//golden-cwd/filejournal/writelease", Replay: durable.ReplayContained, Fingerprint: "7b2cc26328ece18e19fe0b6f07b435f402ea1d4000890381f54fb7a7eb4a413e"},
		{Name: "bash", Type: "*orchestrate.leasedParentTool", Version: "1//golden-cwd/writelease", Replay: durable.ReplayUnsafe, Fingerprint: "a9b531b206712d0f54616d6240e253036126423872ccf1ff836766b783e66e48"},
		{Name: "update_plan", Type: "codingtools.updatePlanTool", Version: "1/update_plan", Replay: durable.ReplaySafe, Fingerprint: "c7d19ce215259428db6979a67f32cdaed3a567a7ccfb5d073709dca51f5cb392"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "4/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "4e5c17c4b6354a2eaf6841a53f32dcfddcfd5f7ec9db829fb7edc432e3a8a608"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})

	// 4. Exec readonly mode (RestrictedHostBackend + ModeReadOnly + treeMgr.Tools)
	host.runtime.effPolicy.SandboxMode = policy.SandboxReadOnly
	host.sandboxRunnerFactory = func(policy.EffectivePolicy, codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
		return &cliTestRunner{kind: "ro"}, nil
	}
	roTools, err := host.buildModeTools(ctx, res, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenTools(t, "exec_readonly", roTools, canonCWD, []goldenToolRecord{
		{Name: "read", Type: "codingtools.backendTool", Version: "2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "c8c0412d2bbd7d25f379a70b2e1afea7ae898193b42b26befc0c0b19bdb587c0"},
		{Name: "bash", Type: "codingtools.backendTool", Version: "2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplayUnsafe, Fingerprint: "4195020481c94827ff41ecc959a2ebd1c7e47a1c738d8528a888a28482a89386"},
		{Name: "update_plan", Type: "codingtools.updatePlanTool", Version: "1/update_plan", Replay: durable.ReplaySafe, Fingerprint: "c7d19ce215259428db6979a67f32cdaed3a567a7ccfb5d073709dca51f5cb392"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "4/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "4e5c17c4b6354a2eaf6841a53f32dcfddcfd5f7ec9db829fb7edc432e3a8a608"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})
}
