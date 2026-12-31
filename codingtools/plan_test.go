package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

func TestNewUpdatePlanToolSpecAndReplayPolicy(t *testing.T) {
	tl := NewUpdatePlanTool()
	spec := tl.Spec()
	if spec.Name != UpdatePlanToolName {
		t.Fatalf("Spec().Name = %q, want %q", spec.Name, UpdatePlanToolName)
	}
	if strings.TrimSpace(spec.Description) == "" {
		t.Fatal("Spec().Description must not be empty")
	}
	var schema map[string]any
	if err := json.Unmarshal(spec.Parameters, &schema); err != nil {
		t.Fatalf("Spec().Parameters invalid JSON: %v", err)
	}
	if schema["type"] != "object" || schema["additionalProperties"] != false {
		t.Fatalf("unexpected schema root: %+v", schema)
	}
	replay, ok := tl.(agent.ReplaySafeTool)
	if !ok || !replay.ReplaySafe() {
		t.Fatalf("update_plan must implement agent.ReplaySafeTool and return true")
	}
}

func TestUpdatePlanToolExecuteAndExtractRoundTrip(t *testing.T) {
	tl := NewUpdatePlanTool()
	ctx := context.Background()

	// Defaults: priority -> medium, status -> pending, case-insensitive normalization.
	rawArgs := json.RawMessage(`{
		"entries": [
			{"content": "  inspect repo  ", "priority": "HIGH", "status": "completed"},
			{"content": "write code", "status": "in_progress"},
			{"content": "run tests"}
		]
	}`)
	blocks, err := tl.Execute(ctx, rawArgs, nil)
	if err != nil {
		t.Fatalf("Execute(valid): %v", err)
	}
	if len(blocks) != 1 || blocks[0].Type != "text" {
		t.Fatalf("unexpected result blocks: %+v", blocks)
	}
	for _, want := range []string{
		"Plan updated:",
		"- [completed] inspect repo (high)",
		"- [in_progress] write code (medium)",
		"- [pending] run tests (medium)",
	} {
		if !strings.Contains(blocks[0].Text, want) {
			t.Errorf("summary %q missing %q", blocks[0].Text, want)
		}
	}

	preview, ok := ExtractPlanPreview(blocks)
	if !ok {
		t.Fatal("ExtractPlanPreview returned ok=false")
	}
	wantEntries := []PlanEntry{
		{Content: "inspect repo", Priority: "high", Status: "completed"},
		{Content: "write code", Priority: "medium", Status: "in_progress"},
		{Content: "run tests", Priority: "medium", Status: "pending"},
	}
	if preview.Clear || !slices.Equal(preview.Entries, wantEntries) {
		t.Fatalf("ExtractPlanPreview = %+v, want entries %+v", preview, wantEntries)
	}

	// Lifted ToolPreview round-trip via DecodePlanPreview & sdk.ExtractPlanPreview.
	lifted, rawPreview := agent.TakeToolPreview(blocks)
	if _, ok := ExtractPlanPreview(lifted); ok {
		t.Fatal("lifted blocks should no longer carry ToolPreview")
	}
	decoded, ok := DecodePlanPreview(rawPreview)
	if !ok || decoded.Clear || !slices.Equal(decoded.Entries, wantEntries) {
		t.Fatalf("DecodePlanPreview = (%+v, %v), want %+v", decoded, ok, wantEntries)
	}
	if sdkPreview, ok := sdk.ExtractPlanPreview(blocks); !ok || !slices.Equal(sdkPreview.Entries, wantEntries) {
		t.Fatalf("sdk.ExtractPlanPreview = (%+v, %v)", sdkPreview, ok)
	}

	// Clearing via clear=true or empty entries list.
	for _, clearArgs := range []string{`{"clear":true}`, `{"entries":[]}`, `{}`} {
		blocks, err := tl.Execute(ctx, json.RawMessage(clearArgs), nil)
		if err != nil {
			t.Fatalf("Execute(%s): %v", clearArgs, err)
		}
		if len(blocks) != 1 || blocks[0].Text != "Plan cleared." {
			t.Fatalf("Execute(%s) blocks = %+v", clearArgs, blocks)
		}
		cleared, ok := ExtractPlanPreview(blocks)
		if !ok || !cleared.Clear || len(cleared.Entries) != 0 {
			t.Fatalf("Execute(%s) preview = (%+v, %v), want Clear=true", clearArgs, cleared, ok)
		}
	}
}

func TestUpdatePlanToolValidationErrors(t *testing.T) {
	tl := NewUpdatePlanTool()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := tl.Execute(canceledCtx, json.RawMessage(`{"clear":true}`), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	cases := []struct {
		name    string
		args    string
		wantErr string
	}{
		{"invalid_json", `{`, "invalid arguments"},
		{"null_json", `null`, "invalid arguments"},
		{"trailing_tokens", `{"clear":true}{"x":1}`, "trailing data"},
		{"unknown_field", `{"clear":false,"extra":1}`, "invalid arguments"},
		{"missing_content", `{"entries":[{"status":"pending"}]}`, "entries[0].content is required"},
		{"whitespace_content", `{"entries":[{"content":"   ","status":"pending"}]}`, "entries[0].content is required"},
		{"invalid_priority", `{"entries":[{"content":"step","priority":"urgent","status":"pending"}]}`, "entries[0].priority"},
		{"invalid_status", `{"entries":[{"content":"step","status":"blocked"}]}`, "entries[0].status"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tl.Execute(context.Background(), json.RawMessage(tc.args), nil); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Execute(%s) err = %v, want substring %q", tc.args, err, tc.wantErr)
			}
		})
	}
}

func TestExtractPlanPreviewIgnoresNonPlanBlocks(t *testing.T) {
	otherPreview, err := json.Marshal(ToolPreview{Name: "read", Path: "foo.go"})
	if err != nil {
		t.Fatal(err)
	}
	blocks := []agent.Block{
		{Type: "text", Text: "plain"},
		{Type: "text", Text: "read", ToolPreview: otherPreview},
		{Type: "text", Text: "broken", ToolPreview: json.RawMessage(`{`)},
	}
	if got, ok := ExtractPlanPreview(blocks); ok {
		t.Fatalf("expected ok=false for non-plan blocks, got %+v", got)
	}
}
