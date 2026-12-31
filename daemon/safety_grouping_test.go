package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
	_ "modernc.org/sqlite"
)

type safetyVersionTool struct {
	name    string
	version string
}

func (t safetyVersionTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: t.name, Description: "test tool"}
}

func (t safetyVersionTool) DurableToolVersion() string { return t.version }

func (t safetyVersionTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: "ok"}}, nil
}

// TestCheckRecoverySafetyGroupsToolFingerprintsByConversation verifies that a single
// RawInspection groups tasks by conversation_id and verifies root and child tool
// catalogs independently.
func TestCheckRecoverySafetyGroupsToolFingerprintsByConversation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "grouped.sqlite")

	rootToolV1 := safetyVersionTool{name: "root_tool", version: "root/v1"}
	childToolV1 := safetyVersionTool{name: "child_tool", version: "child/v1"}
	childToolV2 := safetyVersionTool{name: "child_tool", version: "child/v2"}

	// Use a real durablesession to pin root_tool v1 and child_tool v1 in the same DB.
	rootProv := &staticReplyProvider{reply: agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "ok"}}}}
	childEntered := make(chan struct{}, 1)
	childProv := &blockingStreamProvider{entered: childEntered}
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: rootProv,
		Model:    "m",
		Tools:    []agent.Tool{rootToolV1},
	}, durablesession.Options{
		ChildResolver: func(_ context.Context, _ *durablesession.Session, convID string) (durablesession.ChildSpec, error) {
			return durablesession.ChildSpec{
				Config: sdk.Config{
					Provider: childProv,
					Model:    "m",
					Tools:    []agent.Tool{childToolV1},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "root turn"); err != nil {
		t.Fatal(err)
	}
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := s.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
			ConversationID: "child-1",
			TurnKey:        "subagent:child-1:turn:1",
			Prompt:         "child turn",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	s.EnsureBackgroundScheduler()
	<-childEntered
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Inspect once and verify grouped fingerprint matching.
	owner, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("owner.Close: %v", err)
		}
	})
	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Matching root + child catalogs -> safe.
	okRes := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB: dbPath,
		Raw:       raw,
		LiveToolsCandidates: []ToolCandidate{{
			Name:       "active",
			Tools:      []agent.Tool{rootToolV1},
			ChildTools: map[string][]agent.Tool{"child-1": {childToolV1}},
		}},
		CheckLatestWhenIdle: true,
	})
	if !okRes.Safe {
		t.Fatalf("expected matching root+child catalogs to be safe, got %+v", okRes)
	}

	// 2. Drifted child catalog -> tool_fingerprint_mismatch.
	badRes := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB: dbPath,
		Raw:       raw,
		LiveToolsCandidates: []ToolCandidate{{
			Name:       "active",
			Tools:      []agent.Tool{rootToolV1},
			ChildTools: map[string][]agent.Tool{"child-1": {childToolV2}},
		}},
		CheckLatestWhenIdle: true,
	})
	if badRes.Safe || badRes.Reason != "tool_fingerprint_mismatch" {
		t.Fatalf("expected child tool fingerprint mismatch, got %+v", badRes)
	}

	// 3. Missing child catalog when child has live generation -> rejected (never silently passes).
	missingChildRes := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB: dbPath,
		Raw:       raw,
		LiveToolsCandidates: []ToolCandidate{{
			Name:  "active",
			Tools: []agent.Tool{rootToolV1},
		}},
		CheckLatestWhenIdle: true,
	})
	if missingChildRes.Safe || missingChildRes.Reason != "tool_fingerprint_mismatch" {
		t.Fatalf("expected missing child catalog to be rejected, got %+v", missingChildRes)
	}
}

type childDriftTestFactory struct {
	rootTools  []agent.Tool
	childTools map[string][]agent.Tool
}

func (f *childDriftTestFactory) OpenSession(_ context.Context, _ SessionOpenParams) (ManagedSession, error) {
	return nil, errors.New("OpenSession must not be called when child fingerprint drifts")
}

func (f *childDriftTestFactory) BuildToolCatalog(_ context.Context, _ SessionOpenParams) ([]agent.Tool, func() error, error) {
	return f.rootTools, nil, nil
}

func (f *childDriftTestFactory) BuildToolCandidate(_ context.Context, name string, _ SessionOpenParams, childConvIDs []string, _ durable.RawInspection) (ToolCandidate, func() error, error) {
	childMap := make(map[string][]agent.Tool, len(childConvIDs))
	for _, cid := range childConvIDs {
		if tools, ok := f.childTools[cid]; ok {
			childMap[cid] = tools
		}
	}
	return ToolCandidate{Name: name, Tools: f.rootTools, ChildTools: childMap}, nil, nil
}

// TestSupervisorBlocksDriftedSubagentToolCatalog verifies that ReconcileSupervisedRuns
// checks active subagent tool catalogs and transitions the run to needs_attention
// when a child tool version drifts (even when the root tool catalog still matches).
func TestSupervisorBlocksDriftedSubagentToolCatalog(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir, err := os.MkdirTemp("/tmp", "dura-sup-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dataDir); err != nil {
			t.Errorf("remove dataDir: %v", err)
		}
	})
	workDir := t.TempDir()
	dbPath := filepath.Join(dataDir, "sess-child-drift.sqlite")
	journalDir := filepath.Join(dataDir, "sess-child-drift.journal")

	rootToolV1 := safetyVersionTool{name: "root_tool", version: "root/v1"}
	childToolV1 := safetyVersionTool{name: "child_tool", version: "child/v1"}
	childToolV2 := safetyVersionTool{name: "child_tool", version: "child/v2"}

	rootProv := &staticReplyProvider{reply: agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "ok"}}}}
	childEntered := make(chan struct{}, 1)
	childProv := &blockingStreamProvider{entered: childEntered}
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: rootProv,
		Model:    "m",
		Tools:    []agent.Tool{rootToolV1},
	}, durablesession.Options{
		ChildResolver: func(_ context.Context, _ *durablesession.Session, _ string) (durablesession.ChildSpec, error) {
			return durablesession.ChildSpec{
				Config: sdk.Config{
					Provider: childProv,
					Model:    "m",
					Tools:    []agent.Tool{childToolV1},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "root turn"); err != nil {
		t.Fatal(err)
	}
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := s.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
			ConversationID: "child-1",
			TurnKey:        "subagent:child-1:turn:1",
			Prompt:         "child turn",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	s.EnsureBackgroundScheduler()
	<-childEntered
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	d, err := Start(ctx, Config{
		DataDir:            dataDir,
		DisableMemoryLoops: true,
		SessionFactory: &childDriftTestFactory{
			rootTools:  []agent.Tool{rootToolV1},
			childTools: map[string][]agent.Tool{"child-1": {childToolV2}},
		},
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Errorf("daemon.Close: %v", err)
		}
	})
	if err := d.Store().UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:      "sess-child-drift",
		SessionDB:      dbPath,
		JournalDir:     journalDir,
		CWD:            workDir,
		Model:          "m",
		ActiveExecMode: "host",
		State:          RunStateActive,
		BaseTurnKey:    "turn:1",
	}); err != nil {
		t.Fatalf("UpsertSupervisedRun: %v", err)
	}

	// The startup supervisor goroutine may already have claimed the worker slot
	// for this session, causing a direct ReconcileSupervisedRuns call to return
	// early while inspection is still running in the background. Poll until the
	// reconciliation settles.
	var (
		got SupervisedRun
		ok  bool
	)
	deadline := time.Now().Add(5 * time.Second)
	for {
		d.ReconcileSupervisedRuns(ctx)
		got, ok, err = d.Store().GetSupervisedRun(ctx, "sess-child-drift")
		if err != nil || !ok {
			t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
		}
		if got.State != RunStateActive || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got.State != RunStateNeedsAttention || got.Reason != "tool_fingerprint_mismatch" {
		t.Fatalf("expected needs_attention/tool_fingerprint_mismatch, got state=%q reason=%q lastError=%q", got.State, got.Reason, got.LastError)
	}
}

type staticReplyProvider struct {
	reply agent.Reply
}

func (p *staticReplyProvider) Stream(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p.reply, nil
}

type blockingStreamProvider struct {
	entered chan struct{}
}

func (p *blockingStreamProvider) Stream(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	select {
	case p.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return agent.Reply{}, ctx.Err()
}

func TestParseInterruptedRecoveryPolicy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	valid := []struct {
		raw  string
		want InterruptedRecoveryPolicy
	}{
		{"", InterruptedPolicyFailClosed},
		{"   ", InterruptedPolicyFailClosed},
		{"fail-closed", InterruptedPolicyFailClosed},
		{" FAIL-CLOSED ", InterruptedPolicyFailClosed},
		{"auto-continue", InterruptedPolicyAutoContinue},
		{" Auto-Continue ", InterruptedPolicyAutoContinue},
	}
	for _, tc := range valid {
		got, err := ParseInterruptedRecoveryPolicy(tc.raw)
		if err != nil {
			t.Fatalf("ParseInterruptedRecoveryPolicy(%q) error = %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseInterruptedRecoveryPolicy(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	for _, bad := range []string{"always", "never", "continue", "fail_closed", "auto_continue"} {
		if got, err := ParseInterruptedRecoveryPolicy(bad); err == nil {
			t.Fatalf("ParseInterruptedRecoveryPolicy(%q) = %q, want error", bad, got)
		}
	}
}

func makeSubagentsRawDoc(t *testing.T, agents map[string]orchestrate.SubagentRecord) map[string]durable.Document {
	t.Helper()
	payload, err := json.Marshal(orchestrate.SubagentTreeState{Agents: agents})
	if err != nil {
		t.Fatalf("marshal subagents: %v", err)
	}
	return map[string]durable.Document{
		orchestrate.SubagentsDocument.Key: {
			Key:     orchestrate.SubagentsDocument.Key,
			Version: orchestrate.SubagentsDocument.Version,
			Value:   payload,
		},
	}
}

func mustMarshalPolicySnapshot(t *testing.T, mode policy.SandboxMode) string {
	t.Helper()
	raw, err := (policy.EffectivePolicy{
		Version:     policy.PolicySnapshotVersion,
		SandboxMode: mode,
	}).MarshalSnapshot()
	if err != nil {
		t.Fatalf("MarshalSnapshot(%s): %v", mode, err)
	}
	return raw
}

func TestBuildConversationSandboxModes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	roSnap := mustMarshalPolicySnapshot(t, policy.SandboxReadOnly)
	wwSnap := mustMarshalPolicySnapshot(t, policy.SandboxWorkspaceWrite)

	t.Run("read_only_root_proven", func(t *testing.T) {
		modes := buildConversationSandboxModes(SupervisedRun{
			ActiveExecMode:   "read-only",
			ActivePolicyJSON: roSnap,
		}, durable.RawInspection{})
		if modes[durable.RootConversationID] != policy.SandboxReadOnly {
			t.Fatalf("root mode = %q, want read-only", modes[durable.RootConversationID])
		}
	})

	t.Run("legacy_readonly_alias_matches_snapshot", func(t *testing.T) {
		modes := buildConversationSandboxModes(SupervisedRun{
			ActiveExecMode:   "readonly",
			ActivePolicyJSON: roSnap,
		}, durable.RawInspection{})
		if modes[durable.RootConversationID] != policy.SandboxReadOnly {
			t.Fatalf("root mode = %q, want read-only", modes[durable.RootConversationID])
		}
	})

	t.Run("pending_mode_switch_forces_nil", func(t *testing.T) {
		for name, run := range map[string]SupervisedRun{
			"pending_exec_mode": {
				ActiveExecMode:   "read-only",
				ActivePolicyJSON: roSnap,
				PendingExecMode:  "workspace-write",
			},
			"pending_policy_json": {
				ActiveExecMode:    "read-only",
				ActivePolicyJSON:  roSnap,
				PendingPolicyJSON: wwSnap,
			},
		} {
			if modes := buildConversationSandboxModes(run, durable.RawInspection{}); modes != nil {
				t.Fatalf("%s: expected nil modes on pending switch, got %+v", name, modes)
			}
		}
	})

	t.Run("missing_invalid_or_conflicting_policy_forces_nil", func(t *testing.T) {
		cases := map[string]SupervisedRun{
			"empty":           {},
			"bad_exec_mode":   {ActiveExecMode: "bogus"},
			"bad_policy_json": {ActivePolicyJSON: "{not-json"},
			"disagree": {
				ActiveExecMode:   "read-only",
				ActivePolicyJSON: wwSnap,
			},
			"read_only_with_network_access": {
				ActiveExecMode: "read-only",
				ActivePolicyJSON: func() string {
					raw, err := (policy.EffectivePolicy{
						Version:       policy.PolicySnapshotVersion,
						SandboxMode:   policy.SandboxReadOnly,
						NetworkAccess: true,
					}).MarshalSnapshot()
					if err != nil {
						t.Fatal(err)
					}
					return raw
				}(),
			},
			"read_only_with_bad_sandbox_policy_json": {
				ActiveExecMode:          "read-only",
				ActiveSandboxPolicyJSON: "{corrupt",
			},
			"read_only_with_writable_sandbox_policy": {
				ActiveExecMode:          "read-only",
				ActiveSandboxPolicyJSON: `{"root":"/tmp","read_only":false,"allow_network":false}`,
			},
			"read_only_with_network_sandbox_policy": {
				ActiveExecMode:          "read-only",
				ActiveSandboxPolicyJSON: `{"root":"/tmp","read_only":true,"allow_network":true}`,
			},
			"read_only_with_writable_roots_sandbox_policy": {
				ActiveExecMode:          "read-only",
				ActiveSandboxPolicyJSON: `{"root":"/tmp","read_only":true,"writable_roots":["/tmp"]}`,
			},
		}
		for name, run := range cases {
			if modes := buildConversationSandboxModes(run, durable.RawInspection{}); modes != nil {
				t.Fatalf("%s: expected nil modes, got %+v", name, modes)
			}
		}

		// Valid offline read-only sandbox policy JSON is accepted.
		validModes := buildConversationSandboxModes(SupervisedRun{
			ActiveExecMode:          "read-only",
			ActiveSandboxPolicyJSON: `{"root":"/tmp","read_only":true,"allow_network":false}`,
		}, durable.RawInspection{})
		if validModes[durable.RootConversationID] != policy.SandboxReadOnly {
			t.Fatalf("valid offline read-only sandbox policy modes = %+v, want read-only", validModes)
		}
	})

	t.Run("mixed_parent_and_subagent_isolation", func(t *testing.T) {
		raw := durable.RawInspection{
			Documents: makeSubagentsRawDoc(t, map[string]orchestrate.SubagentRecord{
				"sub-ro": {ID: "sub-ro", Depth: 1, Sandbox: "read-only", Network: false},
				"sub-ww": {ID: "sub-ww", Depth: 1, Sandbox: "workspace-write", Network: false},
				// Invalid combinations must be omitted (fail-closed):
				"sub-ro-net":    {ID: "sub-ro-net", Depth: 1, Sandbox: "read-only", Network: true},
				"sub-exceed":    {ID: "sub-exceed", Depth: 1, Sandbox: "danger-full-access"},
				"sub-unknown":   {ID: "sub-unknown", Depth: 1, Sandbox: "mystery"},
				"grand-ro":      {ID: "grand-ro", ParentID: "sub-ww", Depth: 2, Sandbox: "read-only"},
				"grand-orphan":  {ID: "grand-orphan", ParentID: "missing", Depth: 2, Sandbox: "read-only"},
				"grand-cycle-a": {ID: "grand-cycle-a", ParentID: "grand-cycle-b", Depth: 2, Sandbox: "read-only"},
				"grand-cycle-b": {ID: "grand-cycle-b", ParentID: "grand-cycle-a", Depth: 2, Sandbox: "read-only"},
			}),
		}
		modes := buildConversationSandboxModes(SupervisedRun{
			ActiveExecMode:   "workspace-write",
			ActivePolicyJSON: wwSnap,
		}, raw)
		if modes[durable.RootConversationID] != policy.SandboxWorkspaceWrite {
			t.Fatalf("root mode = %q, want workspace-write", modes[durable.RootConversationID])
		}
		if modes["sub-ro"] != policy.SandboxReadOnly {
			t.Fatalf("sub-ro mode = %q, want read-only", modes["sub-ro"])
		}
		if modes["sub-ww"] != policy.SandboxWorkspaceWrite {
			t.Fatalf("sub-ww mode = %q, want workspace-write", modes["sub-ww"])
		}
		if modes["grand-ro"] != policy.SandboxReadOnly {
			t.Fatalf("grand-ro mode = %q, want read-only", modes["grand-ro"])
		}
		for _, omitted := range []string{"sub-ro-net", "sub-exceed", "sub-unknown", "grand-orphan", "grand-cycle-a", "grand-cycle-b"} {
			if got, ok := modes[omitted]; ok {
				t.Fatalf("expected %s omitted (fail-closed), got %q", omitted, got)
			}
		}
	})

	t.Run("corrupt_subagents_doc_forces_nil", func(t *testing.T) {
		raw := durable.RawInspection{
			Documents: map[string]durable.Document{
				orchestrate.SubagentsDocument.Key: {
					Key:     orchestrate.SubagentsDocument.Key,
					Version: orchestrate.SubagentsDocument.Version,
					Value:   json.RawMessage(`{corrupt`),
				},
			},
		}
		if modes := buildConversationSandboxModes(SupervisedRun{ActiveExecMode: "read-only"}, raw); modes != nil {
			t.Fatalf("expected nil on corrupt dura.subagents, got %+v", modes)
		}
	})
}

func TestCheckRecoverySafetyInterruptedClassificationAndSummaries(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()

	t.Run("mixed_workspace_write_parent_and_read_only_subagent", func(t *testing.T) {
		modes := map[string]policy.SandboxMode{
			durable.RootConversationID: policy.SandboxWorkspaceWrite,
			"sub-ro":                   policy.SandboxReadOnly,
		}
		longPayload := strings.Repeat("中文", 150) // > 256 bytes UTF-8
		argsJSON, err := json.Marshal(map[string]string{"payload": longPayload})
		if err != nil {
			t.Fatal(err)
		}

		res := CheckRecoverySafety(ctx, SafetyCheckInput{
			ConversationSandboxModes: modes,
			Raw: durable.RawInspection{
				Exists: true,
				Tools: []durable.RawToolRecord{
					{
						TaskID:         1,
						Key:            "k-root-bash",
						ConversationID: durable.RootConversationID,
						IntentID:       "intent-root-bash",
						Name:           "bash",
						Arguments:      json.RawMessage(`{"command":"rm -rf tmp && echo done"}`),
						PartialOutput:  "partial root line\n",
						ReplayPolicy:   durable.ReplayUnsafe,
						Status:         durable.ToolIntentStatus,
					},
					{
						TaskID:         2,
						Key:            "k-sub-bash",
						ConversationID: "sub-ro",
						IntentID:       "intent-sub-bash",
						Name:           "bash",
						Arguments:      json.RawMessage(`{"command":"ls -la"}`),
						PartialOutput:  "total 4\n",
						ReplayPolicy:   durable.ReplayUnsafe,
						Status:         durable.ToolIntentStatus,
					},
					{
						TaskID:         3,
						Key:            "k-custom",
						ConversationID: durable.RootConversationID,
						IntentID:       "intent-custom",
						Name:           "deploy_webhook",
						Arguments:      argsJSON,
						ReplayPolicy:   durable.ReplayUnsafe,
						Status:         durable.ToolInterrupted,
					},
				},
			},
		})
		if res.Safe || res.Reason != "replay_unsafe_interrupted" {
			t.Fatalf("expected Safe=false replay_unsafe_interrupted, got %+v", res)
		}
		if len(res.BlockingIntents) != 2 || res.BlockingIntents[0] != "intent-custom" || res.BlockingIntents[1] != "intent-root-bash" {
			t.Fatalf("BlockingIntents = %v, want [intent-custom intent-root-bash]", res.BlockingIntents)
		}
		if len(res.InterruptedTools) != 2 {
			t.Fatalf("InterruptedTools = %+v, want 2 items", res.InterruptedTools)
		}
		custom := res.InterruptedTools[0]
		if custom.IntentID != "intent-custom" || custom.Command != "" || !utf8.ValidString(custom.ArgumentsPreview) || len(custom.ArgumentsPreview) > maxArgumentsPreviewBytes || !strings.HasSuffix(custom.ArgumentsPreview, "...") {
			t.Fatalf("unexpected custom summary: %+v", custom)
		}
		rootBash := res.InterruptedTools[1]
		if rootBash.IntentID != "intent-root-bash" || rootBash.ToolName != "bash" || rootBash.Command != "rm -rf tmp && echo done" || rootBash.PartialOutput != "partial root line\n" || rootBash.AutoContinueKind != "" {
			t.Fatalf("unexpected rootBash summary: %+v", rootBash)
		}
		if !strings.Contains(res.Details, "intent-root-bash") || !strings.Contains(res.Details, "bash") || !strings.Contains(res.Details, "partial=") {
			t.Fatalf("Details missing human-readable summary: %q", res.Details)
		}
		if len(res.AutoContinuedTools) != 1 || res.AutoContinuedTools[0].IntentID != "intent-sub-bash" || res.AutoContinuedTools[0].AutoContinueKind != "read_only_bash" {
			t.Fatalf("AutoContinuedTools = %+v, want [intent-sub-bash read_only_bash]", res.AutoContinuedTools)
		}
	})

	t.Run("historical_interrupted_bash_blocked_even_in_read_only", func(t *testing.T) {
		res := CheckRecoverySafety(ctx, SafetyCheckInput{
			ConversationSandboxModes: map[string]policy.SandboxMode{
				durable.RootConversationID: policy.SandboxReadOnly,
			},
			Raw: durable.RawInspection{
				Exists: true,
				Tools: []durable.RawToolRecord{
					{
						TaskID:         1,
						Key:            "k-old-write-bash",
						ConversationID: durable.RootConversationID,
						IntentID:       "intent-old-write-bash",
						Name:           "bash",
						Arguments:      json.RawMessage(`{"command":"rm -rf build"}`),
						ReplayPolicy:   durable.ReplayUnsafe,
						Status:         durable.ToolInterrupted,
					},
				},
			},
		})
		if res.Safe || res.Reason != "replay_unsafe_interrupted" {
			t.Fatalf("historical ToolInterrupted bash must stay blocked even after switching to read-only, got %+v", res)
		}
		if len(res.AutoContinuedTools) != 0 {
			t.Fatalf("expected 0 AutoContinuedTools, got %+v", res.AutoContinuedTools)
		}
	})

	t.Run("preserves_auto_continued_tools_when_candidates_present", func(t *testing.T) {
		res := CheckRecoverySafety(ctx, SafetyCheckInput{
			InterruptedPolicy: InterruptedPolicyAutoContinue,
			LiveToolsCandidates: []ToolCandidate{{
				Name:  "active",
				Tools: []agent.Tool{safetyVersionTool{name: "bash", version: "v1"}},
			}},
			Raw: durable.RawInspection{
				Exists: true,
				Tools: []durable.RawToolRecord{
					{
						TaskID:         1,
						Key:            "k-1",
						ConversationID: durable.RootConversationID,
						IntentID:       "intent-policy-1",
						Name:           "bash",
						Arguments:      json.RawMessage(`{"command":"make build"}`),
						PartialOutput:  "compiling...\n",
						ReplayPolicy:   durable.ReplayUnsafe,
						Status:         durable.ToolIntentStatus,
					},
				},
			},
		})
		if !res.Safe || res.MatchedCandidate != "active" {
			t.Fatalf("expected Safe=true active, got %+v", res)
		}
		if len(res.AutoContinuedTools) != 1 || res.AutoContinuedTools[0].AutoContinueKind != "policy" {
			t.Fatalf("AutoContinuedTools lost across candidate return path: %+v", res.AutoContinuedTools)
		}
	})
}

func TestStoreMigrationAndInterruptedPolicyValidation(t *testing.T) {
	home := t.TempDir()
	dataDir := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	ctx := context.Background()

	// 1. Reject invalid Daemon Config.InterruptedPolicy on Start.
	if d, err := Start(ctx, Config{
		DataDir:            filepath.Join(dataDir, "bad-cfg"),
		HomeDir:            home,
		DisableMemoryLoops: true,
		InterruptedPolicy:  InterruptedRecoveryPolicy("bogus"),
	}); err == nil {
		_ = d.Close()
		t.Fatal("expected daemon.Start to reject invalid InterruptedPolicy")
	}

	// 2. Construct an existing pre-Wave-2A daemon.db missing interrupted_policy
	// and interrupted_tools_json across supervised_runs, scheduled_jobs, and event_queue.
	dbPath := filepath.Join(dataDir, "legacy-daemon.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	legacyDDL := []string{
		`CREATE TABLE supervised_runs (
			session_id TEXT PRIMARY KEY,
			session_db TEXT NOT NULL UNIQUE,
			journal_dir TEXT NOT NULL DEFAULT '',
			cwd TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT 'acp',
			state TEXT NOT NULL DEFAULT 'idle',
			reason TEXT NOT NULL DEFAULT '',
			incident_seq INTEGER NOT NULL DEFAULT 0,
			acknowledged_intents_json TEXT NOT NULL DEFAULT '[]',
			model TEXT NOT NULL DEFAULT '',
			thinking_level TEXT NOT NULL DEFAULT '',
			approval_mode TEXT NOT NULL DEFAULT 'auto' CHECK (approval_mode IN ('auto', 'external', 'ask')),
			active_exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
			active_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			pending_exec_mode TEXT NOT NULL DEFAULT '',
			pending_sandbox_policy_json TEXT NOT NULL DEFAULT '',
			policy_snapshot_version INTEGER NOT NULL DEFAULT 0,
			active_policy_json TEXT NOT NULL DEFAULT '',
			pending_policy_json TEXT NOT NULL DEFAULT '',
			base_turn_key TEXT NOT NULL DEFAULT '',
			active_attempt_key TEXT NOT NULL DEFAULT '',
			attempt_count INTEGER NOT NULL DEFAULT 0,
			next_retry_at TEXT NOT NULL DEFAULT '',
			ephemeral_mcp_bound INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE scheduled_jobs (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			schedule TEXT NOT NULL,
			cwd TEXT NOT NULL,
			prompt TEXT NOT NULL,
			exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
			model TEXT NOT NULL DEFAULT '',
			policy_json TEXT NOT NULL DEFAULT '',
			enabled INTEGER NOT NULL DEFAULT 1,
			next_run_at TEXT NOT NULL,
			last_run_at TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE event_queue (
			id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL DEFAULT '',
			cwd TEXT NOT NULL,
			prompt TEXT NOT NULL,
			exec_mode TEXT NOT NULL DEFAULT 'workspace-write',
			model TEXT NOT NULL DEFAULT '',
			policy_json TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'queued',
			session_id TEXT NOT NULL DEFAULT '',
			session_db TEXT NOT NULL DEFAULT '',
			journal_dir TEXT NOT NULL DEFAULT '',
			active_attempt_key TEXT NOT NULL DEFAULT '',
			result_summary TEXT NOT NULL DEFAULT '',
			error TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			settled_at TEXT NOT NULL DEFAULT ''
		)`,
		`INSERT INTO supervised_runs (session_id, session_db, cwd, state, created_at, updated_at)
		 VALUES ('s-old', '/tmp/s-old.sqlite', '/tmp', 'active', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z')`,
		`INSERT INTO scheduled_jobs (id, name, schedule, cwd, prompt, next_run_at, created_at, updated_at)
		 VALUES ('job-old', 'old', '@every 1h', '/tmp', 'hi', '2026-12-31T00:00:00Z', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z')`,
		`INSERT INTO event_queue (id, cwd, prompt, status, created_at, updated_at)
		 VALUES ('ev-old', '/tmp', 'hi', 'queued', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z')`,
	}
	for _, stmt := range legacyDDL {
		if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed legacy stmt: %v", err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	// OpenStore migrates seamlessly and idempotently.
	store, err := OpenStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenStore #1 migration: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close #1: %v", err)
	}
	store, err = OpenStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenStore #2 idempotent re-open: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close #2: %v", err)
		}
	}()

	gotRun, ok, err := store.GetSupervisedRun(ctx, "s-old")
	if err != nil || !ok || gotRun.InterruptedPolicy != "" || len(gotRun.InterruptedTools) != 0 {
		t.Fatalf("migrated run = %+v ok=%v err=%v", gotRun, ok, err)
	}

	// Persist and clear InterruptedTools via TransitionNeedsAttention -> ApproveRunForIncident.
	toolSum := InterruptedToolSummary{
		IntentID:      "intent-mig-1",
		ToolName:      "bash",
		Command:       "echo hi",
		PartialOutput: "hi\n",
		Status:        string(durable.ToolIntentStatus),
	}
	if _, _, err := store.TransitionNeedsAttention(ctx, "s-old", "replay_unsafe_interrupted", "blocked", toolSum); err != nil {
		t.Fatalf("TransitionNeedsAttention: %v", err)
	}
	gotRun, ok, err = store.GetSupervisedRun(ctx, "s-old")
	if err != nil || !ok || len(gotRun.InterruptedTools) != 1 || gotRun.InterruptedTools[0].IntentID != "intent-mig-1" || gotRun.InterruptedTools[0].PartialOutput != "hi\n" {
		t.Fatalf("after TransitionNeedsAttention: %+v ok=%v err=%v", gotRun, ok, err)
	}
	approved, err := store.ApproveRunForIncident(ctx, "s-old", "ack-interrupted", []string{"intent-mig-1"}, gotRun.IncidentSeq)
	if err != nil {
		t.Fatalf("ApproveRunForIncident: %v", err)
	}
	if len(approved.InterruptedTools) != 0 {
		t.Fatalf("expected InterruptedTools cleared after approve, got %+v", approved.InterruptedTools)
	}

	// Invalid InterruptedPolicy rejected across all store write paths.
	if err := store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:         "s-bad",
		SessionDB:         filepath.Join(dataDir, "s-bad.sqlite"),
		InterruptedPolicy: InterruptedRecoveryPolicy("nope"),
	}); err == nil {
		t.Fatal("expected UpsertSupervisedRun to reject invalid InterruptedPolicy")
	}
	if _, err := store.AddScheduledJob(ctx, ScheduledJob{
		ID:                "job-bad",
		Schedule:          "@every 1h",
		CWD:               dataDir,
		Prompt:            "test",
		InterruptedPolicy: InterruptedRecoveryPolicy("nope"),
		Enabled:           true,
	}); err == nil {
		t.Fatal("expected AddScheduledJob to reject invalid InterruptedPolicy")
	}
	if _, err := store.EnqueueEvent(ctx, QueueEvent{
		ID:                "ev-bad",
		CWD:               dataDir,
		Prompt:            "test",
		InterruptedPolicy: InterruptedRecoveryPolicy("nope"),
	}); err == nil {
		t.Fatal("expected EnqueueEvent to reject invalid InterruptedPolicy")
	}

	// Valid ScheduledJob InterruptedPolicy propagates into event_queue via AdvanceDueJobs.
	dueAt := time.Now().UTC().Add(-time.Minute)
	if _, err := store.AddScheduledJob(ctx, ScheduledJob{
		ID:                "job-auto",
		Schedule:          "@every 1h",
		CWD:               dataDir,
		Prompt:            "run",
		InterruptedPolicy: InterruptedPolicyAutoContinue,
		Enabled:           true,
		NextRunAt:         formatTS(dueAt),
	}); err != nil {
		t.Fatalf("AddScheduledJob(job-auto): %v", err)
	}
	n, err := store.AdvanceDueJobs(ctx, time.Now().UTC(), ParseSchedule)
	if err != nil || n < 1 {
		t.Fatalf("AdvanceDueJobs = (%d, %v), want >= 1", n, err)
	}
	evID := "job:job-auto:" + formatTS(dueAt)
	ev, found, err := store.GetQueueEvent(ctx, evID)
	if err != nil || !found || ev.InterruptedPolicy != InterruptedPolicyAutoContinue {
		t.Fatalf("propagated queue event = %+v found=%v err=%v, want auto-continue", ev, found, err)
	}
}
