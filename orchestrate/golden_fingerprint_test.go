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
	const marker = "/2/sandbox-ro/"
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
		Pool:       pool,
		WorkDir:    canonCWD,
		StateDir:   journalDir,
		ParentMode: "host",
		MaxDepth:   2,
	})
	cfg := mgr.config()

	// 1. Subagent readonly (depth 1 < MaxDepth 2 -> includes nested subagent tools)
	roTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "sa-ro",
		Depth:   1,
		Mode:    "readonly",
		WorkDir: canonCWD,
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenSubagentTools(t, "subagent_readonly", roTools, canonCWD, []goldenSubagentToolRecord{
		{Name: "read", Type: "codingtools.backendTool", Version: "subagent/2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "4434ef65a7871070c3763dcbdf36accbd4719dbdcdeef23da07b756ef6670e7f"},
		{Name: "grep", Type: "codingtools.backendTool", Version: "subagent/2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "2ddba7146c6e68f89165f9e17b82b609613839685fcf0e104adf49551bf94738"},
		{Name: "find", Type: "codingtools.backendTool", Version: "subagent/2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "2aa6294c8c5ed51a03040ea3027c0341e7a3b965df8c23db239d2443d4b27e72"},
		{Name: "ls", Type: "codingtools.backendTool", Version: "subagent/2/sandbox-ro/<policy-hash>//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "81274cbdd30dbd7b8915c2f412a357f34571fcd3c5f16f9f0150ce32f8d9eb3e"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "81ef29bf6ae26ae1dd47220ba1266edbec14906b66da3c58b9870c9df4cb2e00"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})

	// 2. Subagent host (confined read/write/edit with guardedSubagentFileTool + nested subagent tools)
	hostTools, err := buildTestChildTools(t, mgr, t.Context(), nil, SubagentRecord{
		ID:      "sa-host",
		Depth:   1,
		Mode:    "host",
		WorkDir: canonCWD,
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	assertGoldenSubagentTools(t, "subagent_host", hostTools, canonCWD, []goldenSubagentToolRecord{
		{Name: "read", Type: "codingtools.backendTool", Version: "subagent/2/restricted-rw//golden-cwd", Replay: durable.ReplaySafe, Fingerprint: "9f82b1d7dc5ad0bbbf6578baaf69dff910300601460918cec8390f006db37f21"},
		{Name: "write", Type: "orchestrate.guardedSubagentFileTool", Version: "subagent/2/restricted-rw//golden-cwd/filejournal/confined", Replay: durable.ReplayContained, Fingerprint: "311b13fbc6105c0f28faba201c2474d004665385385246bb33ca37cce48316e9"},
		{Name: "edit", Type: "orchestrate.guardedSubagentFileTool", Version: "subagent/2/restricted-rw//golden-cwd/filejournal/confined", Replay: durable.ReplayContained, Fingerprint: "1388940362238eb78c1cd1406c3aeeb6f1e87c1152d494bcf30fb562d061acdb"},
		{Name: "spawn_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/spawn_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "81ef29bf6ae26ae1dd47220ba1266edbec14906b66da3c58b9870c9df4cb2e00"},
		{Name: "send_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/send_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8d3428ef43dfad7b0b044b44e755db17055bd020ed543e4fae2848f1a3a6d6d1"},
		{Name: "wait_subagents", Type: "durabletool.ToolRegistration", Version: "1/tree/wait_subagents", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "8dc71295759fe6bf5882f7c9446b267cb3f43f0ffa558e3512e66ab32eb30135"},
		{Name: "inspect_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/inspect_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "c1dd1700a1fffac3e32e8858f8f89cd672a2bfbab2135a70ef6a2976927bcee5"},
		{Name: "cancel_subagent", Type: "durabletool.ToolRegistration", Version: "1/tree/cancel_subagent", Replay: durable.ReplaySafe, Resumable: true, Fingerprint: "ed06a87e0eb809a01dc615ac7be44297b10c5eeb5ec4be434c060fa4e707a60d"},
	})
}
