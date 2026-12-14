package orchestrate

import (
	"bytes"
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
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

type goldenSubagentToolRecord struct {
	Name        string
	Type        string
	Version     string
	Replay      durable.ReplayPolicy
	Resumable   bool
	Fingerprint string
}

func computeGoldenSubagentToolRecord(t *testing.T, tool agent.Tool, realRoot string) goldenSubagentToolRecord {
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
	normVersion := strings.ReplaceAll(version, realRoot, "/golden-cwd")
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
	return goldenSubagentToolRecord{
		Name:        spec.Name,
		Type:        typeName,
		Version:     normVersion,
		Replay:      policy,
		Resumable:   resumable,
		Fingerprint: fmt.Sprintf("%x", fp),
	}
}

func normalizeGoldenPolicyHash(version string) string {
	const marker = "2/sandbox-fake-sbx/"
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

func assertGoldenSubagentTools(t *testing.T, label string, tools []agent.Tool, realRoot string, want []goldenSubagentToolRecord) {
	t.Helper()
	if len(tools) != len(want) {
		t.Fatalf("%s: tool count = %d, want %d", label, len(tools), len(want))
	}
	for i, tool := range tools {
		got := computeGoldenSubagentToolRecord(t, tool, realRoot)
		if got != want[i] {
			t.Errorf("%s[%d] (%s) mismatch:\n  got:  %+v\n  want: %+v", label, i, got.Name, got, want[i])
		}
	}
}

func TestGoldenSubagentToolFingerprints(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_HOME", filepath.Join(homeDir, ".dura"))
	t.Setenv("DURA_DATA_DIR", filepath.Join(homeDir, "data"))
	cwdDir := t.TempDir()
	canonCWD, err := filepath.EvalSymlinks(cwdDir)
	if err != nil {
		t.Fatal(err)
	}
	journalDir := t.TempDir()

	pool := NewPool(PoolConfig{
		MaxConcurrency: 2,
		AllowedMode:    codingtools.ModeExecute,
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:              pool,
		WorkDir:           canonCWD,
		StateDir:          journalDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          2,
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &fakeChildSandboxRunner{}, nil
		},
	})
	cfg := mgr.config()

	// 1. Subagent readonly (depth 1 < MaxDepth 2 -> includes nested subagent tools)
	roTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "sa-ro",
		Depth:   1,
		Sandbox: "read-only",
		WorkDir: canonCWD,
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenSubagentTools(t, "subagent_readonly", roTools, canonCWD, []goldenSubagentToolRecord{
		{Name: "read", Type: "codingtools.backendTool", Version: "2/sandbox-fake-sbx/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "5cd4113d155f676f590180d17f5185571612da4d32c9a8b5f9ca5145330c64e1"},
		{Name: "bash", Type: "codingtools.backendTool", Version: "2/sandbox-fake-sbx/<policy-hash>//golden-cwd", Replay: durable.ReplayUnsafe, Fingerprint: "75a1324eaa9d76e82da0b3e70364550ec93e73fd65ed970bbba870da6db0b56e"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "4/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "4e5c17c4b6354a2eaf6841a53f32dcfddcfd5f7ec9db829fb7edc432e3a8a608"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})

	// 2. Workspace-write child (scoped journal + nested subagent tools)
	writeTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "sa-write",
		Depth:   1,
		Sandbox: "workspace-write",
		WorkDir: canonCWD,
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenSubagentTools(t, "subagent_workspace_write", writeTools, canonCWD, []goldenSubagentToolRecord{
		{Name: "read", Type: "codingtools.backendTool", Version: "2/sandbox-fake-sbx/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "5cd4113d155f676f590180d17f5185571612da4d32c9a8b5f9ca5145330c64e1"},
		{Name: "edit", Type: "filejournal.containedFileTool", Version: "2/sandbox-fake-sbx/<policy-hash>//golden-cwd/filejournal", Replay: durable.ReplayContained, Fingerprint: "bb350937271d8ed99f749440d450ade9f231368c3a75ec51c093b781a1b36961"},
		{Name: "bash", Type: "codingtools.backendTool", Version: "2/sandbox-fake-sbx/<policy-hash>//golden-cwd", Replay: durable.ReplayUnsafe, Fingerprint: "75a1324eaa9d76e82da0b3e70364550ec93e73fd65ed970bbba870da6db0b56e"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "4/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "4e5c17c4b6354a2eaf6841a53f32dcfddcfd5f7ec9db829fb7edc432e3a8a608"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})
}
