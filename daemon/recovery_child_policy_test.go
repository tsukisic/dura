package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
)

func TestRecoveryChildPolicyParity(t *testing.T) {
	for _, journal := range []string{"configured", "default"} {
		t.Run(journal, func(t *testing.T) { testRecoveryChildPolicyParity(t, journal == "configured") })
	}
}

func testRecoveryChildPolicyParity(t *testing.T, configuredJournal bool) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir, work := t.TempDir(), t.TempDir()
	entered := make(chan string, 1)
	prov := &recoveryPolicyProvider{fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		if id := agent.IdentityFromContext(ctx).AgentID; id != "" && id != "root" {
			entered <- id
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return stubProvider{}.Stream(ctx, req, nil)
		}
		return agent.Reply{StopReason: "tool_call", Content: []agent.Block{{
			Type: "tool_call", ID: "spawn", Name: "spawn_subagent",
			Arguments: []byte(`{"id":"policy-child","prompt":"inspect","sandbox":"workspace-write","wait":false}`),
		}}}, nil
	}}
	var mu sync.Mutex
	var policies []codingtools.NormalizedSandboxPolicy
	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir: dir, Provider: prov, Model: "m",
		SandboxRunnerFactory: func(p codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			mu.Lock()
			defer mu.Unlock()
			policies = append(policies, p)
			return noopRunner{}, nil
		},
	})
	pol := policy.EffectivePolicy{
		Version: policy.PolicySnapshotVersion, SandboxMode: policy.SandboxWorkspaceWrite,
		AgentsEnabled: true,
	}
	realDB, alias := filepath.Join(work, "real.sqlite"), filepath.Join(work, "alias.sqlite")
	if err := os.WriteFile(realDB, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realDB, alias); err != nil {
		t.Fatal(err)
	}
	params := SessionOpenParams{
		SessionID: "policy-parity", SessionDB: alias, CWD: work,
		Source: "acp", Model: "m", Policy: &pol,
	}
	journalName := "alias.journal"
	journalParent := work
	if configuredJournal {
		journalName = "real-journal"
		journalParent = dir
		target := filepath.Join(dir, journalName)
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		params.JournalDir = filepath.Join(dir, "journal-link")
		if err := os.Symlink(target, params.JournalDir); err != nil {
			t.Fatal(err)
		}
	}
	session, err := factory.OpenSession(ctx, params)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := session.(*standardManagedSession).ds.Prompt(ctx, "spawn child"); err != nil {
		t.Fatal(err)
	}
	var childID string
	select {
	case childID = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err := durable.AcquireOwnership(params.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Error(err)
		}
	})
	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(p SessionOpenParams, safe bool) {
		t.Helper()
		candidate, closeCandidate, err := factory.BuildToolCandidate(ctx, "active", p, []string{childID}, raw)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := closeCandidate(); err != nil {
				t.Error(err)
			}
		}()
		res := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB: params.SessionDB, Raw: raw, LiveToolsCandidates: []ToolCandidate{candidate},
		})
		if res.Safe != safe || !safe && res.Reason != "tool_fingerprint_mismatch" {
			t.Errorf("recovery safety = %+v, want safe=%t", res, safe)
		}
	}
	check(params, true)
	if len(policies) != 4 {
		t.Fatalf("recorded %d policies, want root and child policies for open and recovery", len(policies))
	}
	canonicalWork, err := filepath.EvalSymlinks(work)
	if err != nil {
		t.Fatal(err)
	}
	for i, actual := range policies {
		if actual.PolicyHash() != policies[i%2].PolicyHash() {
			t.Errorf("policy %d changed during recovery: %v", i, actual.ProtectedPaths)
		}
		if !slices.Contains(actual.ProtectedPaths, filepath.Join(canonicalWork, "alias.sqlite")) {
			t.Errorf("policy %d omitted the database symlink itself: %v", i, actual.ProtectedPaths)
		}

		for _, db := range []string{alias, realDB} {
			for _, suffix := range []string{"", "-wal", "-shm", ".dura-owner.lock", ".name", ".subagents"} {
				if err := actual.CheckWrite(db + suffix); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
					t.Errorf("policy %d allowed %s%s: %v", i, db, suffix, err)
				}
			}
		}
		if err := actual.CheckWrite(filepath.Join(work, "normal.txt")); err != nil {
			t.Errorf("policy %d blocks ordinary writes: %v", i, err)
		}
	}
	canonical, err := filepath.EvalSymlinks(journalParent)
	if err != nil {
		t.Fatal(err)
	}
	journalPath := filepath.Join(canonical, journalName)
	for i, actual := range policies {
		if !slices.Contains(actual.ProtectedPaths, journalPath) {
			t.Errorf("policy %d omitted journal %q from protected paths: %v", i, journalPath, actual.ProtectedPaths)
		}
		for _, target := range []string{journalPath, filepath.Join(journalPath, "entries")} {
			if err := actual.CheckRead(target); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
				t.Errorf("policy %d allowed read of journal target %s: %v", i, target, err)
			}
			if err := actual.CheckWrite(target); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
				t.Errorf("policy %d allowed write of journal target %s: %v", i, target, err)
			}
		}
	}
	if !configuredJournal {
		// On Linux bwrap, a missing default journal inside the writable workspace
		// must fail closed under strict missing-deny enforcement, and mount read-only
		// tmpfs once present.
		bwrapPol := codingtools.WorkspaceWriteSandboxPolicy(work, false, nil)
		bwrapPol.ProtectedPaths = []string{journalPath}
		normBwrap, err := codingtools.NormalizeSandboxPolicy(bwrapPol)
		if err != nil {
			t.Fatalf("NormalizeSandboxPolicy(journal): %v", err)
		}
		args, err := codingtools.BuildBwrapArgs(normBwrap, work, "true")
		if err != nil {
			t.Fatalf("BuildBwrapArgs with existing journal failed: %v", err)
		}
		if !slices.Contains(args, "--remount-ro") || !slices.Contains(args, journalPath) {
			t.Fatalf("BuildBwrapArgs missing read-only journal hide mount: %v", args)
		}
		missingJournal := filepath.Join(canonicalWork, "uncreated.journal")
		bwrapPol.ProtectedPaths = []string{missingJournal}
		normMissing, err := codingtools.NormalizeSandboxPolicy(bwrapPol)
		if err != nil {
			t.Fatalf("NormalizeSandboxPolicy(missing journal): %v", err)
		}
		if _, err := codingtools.BuildBwrapArgs(normMissing, work, "true"); !errors.Is(err, codingtools.ErrSandboxPolicyUnenforceable) {
			t.Fatalf("BuildBwrapArgs with missing default journal in writable root = %v, want ErrSandboxPolicyUnenforceable", err)
		}
	}
	drift := params
	network := pol
	network.NetworkAccess = true
	drift.Policy = &network
	check(drift, true)
	drift = params
	drift.JournalDir = filepath.Join(dir, "different-journal")
	check(drift, false)
	if _, err := os.Stat(drift.JournalDir); !os.IsNotExist(err) {
		t.Fatalf("candidate touched real journal path: %v", err)
	}
}

type recoveryPolicyProvider struct {
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p *recoveryPolicyProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	reply, err := p.fn(ctx, req)
	if err != nil {
		return agent.Reply{}, err
	}
	if emit != nil {
		for _, blk := range reply.Content {
			if err := emit(blk); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return reply, nil
}
