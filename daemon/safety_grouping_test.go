package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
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
	t.Setenv("HOME", t.TempDir())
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
	t.Setenv("HOME", t.TempDir())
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
