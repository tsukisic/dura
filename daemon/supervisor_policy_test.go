package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/internal/policy"
)

type stubProvider struct{}

func (stubProvider) Stream(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
}

type noopRunner struct{}

func (noopRunner) Kind() string { return "noop" }
func (noopRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{}, nil
}
func (noopRunner) Close() error { return nil }

func TestDecodeRunPoliciesPreservesDockerBackendOnLegacySandboxRow(t *testing.T) {
	dockerSnap, err := (policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxWorkspaceWrite,
		SandboxBackend: policy.BackendDocker,
		AgentsEnabled:  true,
	}).MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	activePol, pendingPol := decodeRunPolicies(SupervisedRun{
		PolicySnapshotVersion: policy.PolicySnapshotVersion,
		ActiveExecMode:        "sandbox",
		ActivePolicyJSON:      dockerSnap,
		PendingExecMode:       "sandbox",
		PendingPolicyJSON:     dockerSnap,
	})
	if activePol == nil || activePol.SandboxBackend != policy.BackendDocker || activePol.SandboxMode != policy.SandboxWorkspaceWrite {
		t.Fatalf("active legacy sandbox row with docker snapshot lost docker backend: %+v", activePol)
	}
	if pendingPol == nil || pendingPol.SandboxBackend != policy.BackendDocker || pendingPol.SandboxMode != policy.SandboxWorkspaceWrite {
		t.Fatalf("pending legacy sandbox row with docker snapshot lost docker backend: %+v", pendingPol)
	}
}

func TestCommitModeSwitchRollsBackExecutionOnPersistFailureAndExplicitPolicyDisablesAgents(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sessionDB := filepath.Join(root, "s1.sqlite")
	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir:            root,
		Provider:           stubProvider{},
		Model:              "test-model",
		DefaultSandboxMode: "workspace-write",
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return noopRunner{}, nil
		},
	})

	// 1. Explicit persisted Policy with AgentsEnabled=false must NOT be overridden by EnableSubagents=true.
	polOff := policy.EffectivePolicy{
		Version:        policy.PolicySnapshotVersion,
		SandboxMode:    policy.SandboxWorkspaceWrite,
		SandboxBackend: policy.BackendOS,
		NetworkAccess:  false,
		AgentsEnabled:  false,
	}
	tools, closer, err := factory.BuildToolCatalog(ctx, SessionOpenParams{
		SessionID:       "s1",
		SessionDB:       sessionDB,
		CWD:             workDir,
		Source:          "acp",
		ExecMode:        "workspace-write",
		Model:           "test-model",
		Policy:          &polOff,
		EnableSubagents: true,
	})
	if err != nil {
		t.Fatalf("BuildToolCatalog: %v", err)
	}
	defer func() { _ = closer() }()
	var toolNames []string
	for _, tl := range tools {
		toolNames = append(toolNames, tl.Spec().Name)
	}
	if slices.Contains(toolNames, "spawn_agent") {
		t.Fatalf("explicit AgentsEnabled=false must keep spawn_agent disabled even when EnableSubagents=true, got %v", toolNames)
	}

	// 2. CommitModeSwitch returning error from afterSetExec must roll back live execution & keep policy unchanged.
	sess, err := factory.OpenSession(ctx, SessionOpenParams{
		SessionID: "s1",
		SessionDB: sessionDB,
		CWD:       workDir,
		Source:    "acp",
		ExecMode:  "workspace-write",
		Model:     "test-model",
	})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	netOn := true
	prep, err := sess.PreparePolicySwitch(ctx, policy.PolicyPatch{NetworkAccess: &netOn})
	if err != nil {
		t.Fatalf("PreparePolicySwitch: %v", err)
	}
	defer prep.Cleanup()

	persistBoom := errors.New("simulated sqlite commit failure")
	_, err = sess.CommitModeSwitch(ctx, prep, func() error { return nil }, func(error) error {
		return persistBoom
	})
	if !errors.Is(err, persistBoom) {
		t.Fatalf("expected persistBoom error from CommitModeSwitch, got %v", err)
	}
	std := sess.(*standardManagedSession)
	if std.EffectivePolicy().NetworkAccess {
		t.Fatalf("live effective policy mutated despite persist failure: %+v", std.EffectivePolicy())
	}
	if std.policyVersion != 0 {
		t.Fatalf("policyVersion bumped despite persist failure: %d", std.policyVersion)
	}
}
