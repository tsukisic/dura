package daemon

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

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
	defer func() { _ = owner.Close() }()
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
