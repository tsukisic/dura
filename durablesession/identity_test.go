package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type identityTool struct {
	name     string
	seen     []agent.RequestIdentity
	failOnce bool
}

func (t *identityTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: t.name, Description: "test", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (t *identityTool) ReplaySafe() bool { return true }
func (t *identityTool) Execute(ctx context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	t.seen = append(t.seen, agent.IdentityFromContext(ctx))
	return []agent.Block{{Type: "text", Text: "ok"}}, nil
}

type fnProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f fnProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

func TestIdentityBridgedToToolsAndPersistedAcrossReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "session.sqlite")
	var modelIdentities []agent.RequestIdentity
	calls := 0
	prov := fnProvider(func(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		modelIdentities = append(modelIdentities, agent.IdentityFromContext(ctx))
		calls++
		switch calls {
		case 1:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{
					{Type: "tool_call", ID: "call-ord", Name: "ord", Arguments: json.RawMessage(`{}`)},
					{Type: "tool_call", ID: "call-res", Name: "res", Arguments: json.RawMessage(`{}`)},
				},
			}, nil
		default:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}
	})

	ord := &identityTool{name: "ord"}
	var resSeen []agent.RequestIdentity
	res := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "res", Description: "resumable", Parameters: json.RawMessage(`{"type":"object"}`)},
		Replay:     durable.ReplaySafe,
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			resSeen = append(resSeen, agent.IdentityFromContext(ctx))
			if inv.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "res-ok"}}}}, nil
		},
	}

	cfg := sdk.Config{Provider: prov, Model: "test-model", Tools: []agent.Tool{ord, res}}
	s, err := Open(context.Background(), dbPath, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	promptCtx := agent.WithIdentity(context.Background(), agent.RequestIdentity{TraceID: "trace-persist-1", AgentID: "main"})
	err = s.Prompt(promptCtx, "run tools")
	if !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked, got %v", err)
	}
	tasks, err := s.ToolTasks(context.Background())
	if err != nil || len(tasks) < 2 {
		t.Fatalf("ToolTasks: %v (%+v)", err, tasks)
	}
	var resTaskID durable.TaskID
	for _, task := range tasks {
		if task.Name == "res" {
			resTaskID = task.TaskID
		}
	}
	if _, err := s.SignalTool(context.Background(), resTaskID, "go", json.RawMessage(`true`)); err != nil {
		t.Fatalf("SignalTool: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen without TraceID in context: persisted TraceID must resume seamlessly.
	s2, err := Open(context.Background(), dbPath, cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if s2.TraceID() != "trace-persist-1" {
		t.Fatalf("reopened TraceID = %q", s2.TraceID())
	}
	if err := s2.Resume(context.Background()); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	if len(ord.seen) != 1 || ord.seen[0].TraceID != "trace-persist-1" || ord.seen[0].ToolCallID != "call-ord" || ord.seen[0].IntentID == "" {
		t.Fatalf("unexpected ordinary tool identity: %+v", ord.seen)
	}
	if len(resSeen) != 2 || resSeen[0].TraceID != "trace-persist-1" || resSeen[1].TraceID != "trace-persist-1" || resSeen[1].ToolCallID != "call-res" || resSeen[1].IntentID == "" {
		t.Fatalf("unexpected resumable tool identities: %+v", resSeen)
	}
	if len(modelIdentities) < 2 || modelIdentities[1].TraceID != "trace-persist-1" {
		t.Fatalf("expected reopened model call to preserve trace ID, got %+v", modelIdentities)
	}
}
