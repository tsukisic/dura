package daemon

import (
	"context"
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
			Arguments: []byte(`{"id":"policy-child","prompt":"inspect","mode":"worker","wait":false}`),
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
		SandboxBackend: policy.BackendOS, AgentsEnabled: true,
	}
	params := SessionOpenParams{
		SessionID: "policy-parity", SessionDB: filepath.Join(dir, "session.sqlite"), CWD: work,
		Source: "acp", Model: "m", Policy: &pol,
	}
	journalName := "session.journal"
	if configuredJournal {
		journalName = "real-journal"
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
	check(params, true)
	canonical, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(canonical, "session.sqlite")
	want := []string{db, db + "-wal", db + "-shm", db + ".dura-owner.lock", db + ".name", db + ".subagents", filepath.Join(canonical, journalName)}
	slices.Sort(want)
	if len(policies) != 6 {
		t.Fatalf("recorded %d policies, want a root and child policy per catalog", len(policies))
	}
	for _, i := range []int{1, 3, 5} {
		if actual := policies[i]; !slices.Equal(actual.ProtectedPaths, want) || actual.PolicyHash() != policies[1].PolicyHash() {
			t.Errorf("child policy %d = %+v, want paths %v and hash %s", i, actual, want, policies[1].PolicyHash())
		}
	}
	drift := params
	network := pol
	network.NetworkAccess = true
	drift.Policy = &network
	check(drift, false)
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
