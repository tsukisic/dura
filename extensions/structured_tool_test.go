package extensions

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/tsukisic/gopi/agent"
)

type structuredHookFixture struct {
	calls int
}

func (*structuredHookFixture) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: "fixture"}
}

func (*structuredHookFixture) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: "direct result"}}, nil
}

func (f *structuredHookFixture) ExecuteStructured(context.Context, json.RawMessage) (json.RawMessage, error) {
	f.calls++
	return json.RawMessage(`{"content":[],"isError":true}`), nil
}

func TestStructuredToolKeepsHooks(t *testing.T) {
	fixture := &structuredHookFixture{}
	denied := errors.New("fixture denied")
	hooks := Hooks{
		Version: "1",
		ToolCall: func(_ context.Context, call ToolCall) error {
			if call.ID == "blocked" {
				return denied
			}
			return nil
		},
		ToolResult: func(_ context.Context, result ToolResult) (ToolResult, error) {
			if result.ID != "allowed" || string(result.StructuredOutput) != `{"content":[],"isError":true}` {
				t.Fatalf("hook got %+v", result)
			}
			result.StructuredOutput = json.RawMessage(`{"isError":true,"structuredContent":{"edited":true}}`)
			return result, nil
		},
	}
	wrapped, err := hooks.WrapTools([]agent.Tool{fixture})
	if err != nil {
		t.Fatal(err)
	}
	tool, ok := wrapped[0].(agent.StructuredTool)
	if !ok {
		t.Fatal("hook wrapper lost the structured result interface")
	}
	args := json.RawMessage(`{}`)
	if _, err := tool.ExecuteStructured(agent.WithToolCallID(t.Context(), "blocked"), args); !errors.Is(err, denied) ||
		fixture.calls != 0 {
		t.Fatalf("blocked call returned %v and invoked the tool %d times", err, fixture.calls)
	}
	result, err := tool.ExecuteStructured(agent.WithToolCallID(t.Context(), "allowed"), args)
	if err != nil || fixture.calls != 1 || string(result) != `{"isError":true,"structuredContent":{"edited":true}}` {
		t.Fatalf("allowed call returned %s, %v and invoked the tool %d times", result, err, fixture.calls)
	}
}
