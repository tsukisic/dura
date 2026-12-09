package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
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
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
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

type countingRunner struct {
	closes *atomic.Int32
}

func (r countingRunner) Kind() string { return "counting" }
func (r countingRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{}, nil
}
func (r countingRunner) Close() error {
	if r.closes != nil {
		r.closes.Add(1)
	}
	return nil
}

func TestCommitModeSwitchTaintsAndClosesSessionWhenRollbackFails(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	root := t.TempDir()
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	var runnerCreates atomic.Int32
	var candCloses atomic.Int32
	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir:            root,
		Provider:           stubProvider{},
		Model:              "test-model",
		DefaultSandboxMode: "workspace-write",
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			if runnerCreates.Add(1) == 1 {
				return noopRunner{}, nil
			}
			return countingRunner{closes: &candCloses}, nil
		},
	})
	sessionDB := filepath.Join(root, "s-taint.sqlite")
	sess, err := factory.OpenSession(ctx, SessionOpenParams{
		SessionID: "s-taint",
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

	std := sess.(*standardManagedSession)
	persistBoom := errors.New("simulated sqlite commit failure")
	rollbackBoom := errors.New("simulated SetExecution rollback failure")
	var setCalls atomic.Int32
	std.setExecutionFn = func(p agent.Provider, sys string, tools []agent.Tool) (<-chan struct{}, error) {
		if setCalls.Add(1) == 1 {
			return std.ds.SetExecution(p, sys, tools)
		}
		return nil, rollbackBoom
	}

	netOn := true
	prep, err := sess.PreparePolicySwitch(ctx, policy.PolicyPatch{NetworkAccess: &netOn})
	if err != nil {
		t.Fatalf("PreparePolicySwitch: %v", err)
	}
	defer prep.Cleanup()

	_, err = sess.CommitModeSwitch(ctx, prep, func() error { return nil }, func(error) error {
		return persistBoom
	})
	if err == nil {
		t.Fatal("expected error when both persist and rollback fail")
	}
	if !errors.Is(err, ErrExecutionCatalogInconsistent) || !errors.Is(err, persistBoom) || !errors.Is(err, rollbackBoom) {
		t.Fatalf("expected error wrapping ErrExecutionCatalogInconsistent, persistBoom, and rollbackBoom, got %v", err)
	}
	// Candidate runner must be closed once via tainted session Close(), and calling
	// prep.Cleanup() must not double-close it.
	prep.Cleanup()
	if got := candCloses.Load(); got != 1 {
		t.Fatalf("candidate runner closed %d times, want 1", got)
	}
	// Subsequent operations on the tainted session must fail closed.
	if err := sess.PromptMessageWithKey(ctx, "k1", agent.Message{Role: "user"}); !errors.Is(err, ErrExecutionCatalogInconsistent) {
		t.Fatalf("PromptMessageWithKey on tainted session = %v, want ErrExecutionCatalogInconsistent", err)
	}
	if _, err := sess.PreparePolicySwitch(ctx, policy.PolicyPatch{NetworkAccess: &netOn}); !errors.Is(err, ErrExecutionCatalogInconsistent) {
		t.Fatalf("PreparePolicySwitch on tainted session = %v, want ErrExecutionCatalogInconsistent", err)
	}
}

type fakeJournalOwner struct {
	insp     durable.RawInspection
	inspErr  error
	closeErr error
	closeCnt int
}

func (f *fakeJournalOwner) InspectRaw(context.Context) (durable.RawInspection, error) {
	return f.insp, f.inspErr
}

func (f *fakeJournalOwner) Close() error {
	f.closeCnt++
	return f.closeErr
}

func TestUnfreezeRunJournalsReportsOwnershipCloseError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()

	t.Run("close_error_after_successful_unfreeze", func(t *testing.T) {
		childJDir := filepath.Join(t.TempDir(), "child-j")
		if err := os.MkdirAll(childJDir, 0o700); err != nil {
			t.Fatal(err)
		}
		frozenFile := filepath.Join(childJDir, "frozen")
		if err := os.WriteFile(frozenFile, []byte("frozen"), 0o600); err != nil {
			t.Fatal(err)
		}
		treeBytes, err := json.Marshal(orchestrate.SubagentTreeState{
			Agents: map[string]orchestrate.SubagentRecord{
				"w1": {ID: "w1", Mode: "worker", JournalDir: childJDir},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		closeBoom := errors.New("simulated owner unlock failure")
		owner := &fakeJournalOwner{
			insp: durable.RawInspection{
				Documents: map[string]durable.Document{
					orchestrate.SubagentsDocument.Key: {Key: orchestrate.SubagentsDocument.Key, Value: treeBytes},
				},
			},
			closeErr: closeBoom,
		}
		var unfrozen []string
		err = unfreezeRunJournalsWithAcquire(ctx, SupervisedRun{
			SessionID: "s-close-err",
			SessionDB: filepath.Join(t.TempDir(), "s.sqlite"),
			Reason:    "child_journal_frozen",
		}, &unfrozen, func(string) (journalInspectOwner, error) {
			return owner, nil
		})
		if !errors.Is(err, closeBoom) {
			t.Fatalf("expected ownership close error propagated, got %v", err)
		}
		if owner.closeCnt != 1 {
			t.Fatalf("owner.Close called %d times, want 1", owner.closeCnt)
		}
		if len(unfrozen) != 1 || unfrozen[0] != childJDir {
			t.Fatalf("expected child journal unfrozen before close error, got %v", unfrozen)
		}
	})

	t.Run("close_error_joined_with_inspect_error", func(t *testing.T) {
		inspBoom := errors.New("simulated inspect failure")
		closeBoom := errors.New("simulated owner unlock failure")
		owner := &fakeJournalOwner{inspErr: inspBoom, closeErr: closeBoom}
		var unfrozen []string
		err := unfreezeRunJournalsWithAcquire(ctx, SupervisedRun{
			SessionID: "s-both-err",
			SessionDB: filepath.Join(t.TempDir(), "s.sqlite"),
			Reason:    "child_journal_frozen",
		}, &unfrozen, func(string) (journalInspectOwner, error) {
			return owner, nil
		})
		if !errors.Is(err, inspBoom) || !errors.Is(err, closeBoom) {
			t.Fatalf("expected both inspect and close errors joined, got %v", err)
		}
	})
}
