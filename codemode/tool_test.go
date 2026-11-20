package codemode_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/durable"
)

type testTool struct {
	name string
	run  func(context.Context, json.RawMessage) ([]agent.Block, error)
}

func (t testTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: t.name, Description: "Echo test content", Parameters: json.RawMessage(`{"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}`)}
}

func (t testTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return t.run(ctx, args)
}

type readOnly struct{ testTool }

func (readOnly) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }

type declaredTool struct {
	testTool
	spec agent.ToolSpec
}

func (t declaredTool) Spec() agent.ToolSpec { return t.spec }

func runScript(t *testing.T, tool agent.Tool, code string, timeout int) (string, error) {
	t.Helper()
	args, err := json.Marshal(map[string]any{"code": code, "timeout_ms": timeout})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := tool.Execute(context.Background(), args, nil)
	var text strings.Builder
	for _, block := range blocks {
		text.WriteString(block.Text)
		text.WriteByte('\n')
	}
	return text.String(), err
}

func newTool(t *testing.T, entries ...agent.Tool) agent.Tool {
	t.Helper()
	tool, err := codemode.New(entries)
	if err != nil {
		t.Fatal(err)
	}
	return tool
}

func TestJavaScriptDiscoveryAndNestedCalls(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{}, 2)
	echo := readOnly{testTool{"mcp__some-tool", func(ctx context.Context, args json.RawMessage) ([]agent.Block, error) {
		calls.Add(1)
		var input struct{ Value string }
		if err := json.Unmarshal(args, &input); err != nil {
			return nil, err
		}
		started <- struct{}{}
		// The first call needs both calls to reach the host before it can
		// return. This distinguishes parallel dispatch from serial dispatch.
		if input.Value == "first" {
			for range 2 {
				select {
				case <-started:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
		return []agent.Block{{Type: "text", Text: input.Value}}, nil
	}}}
	tool := newTool(t, echo)
	text, err := runScript(t, tool, `
const [result] = await searchTools("echo");
const declaration = await describeTool(result.name);
text(ALL_TOOLS.map(x => x.name));
text(declaration);
const outcomes = await Promise.allSettled([
  tools.mcp__some_tool({value: "first"}),
  tools["mcp__some-tool"]({value: "second"}),
  tools.mcp__some_tool({value: 7}),
]);
return outcomes.map(x => x.status === "fulfilled" ? x.value : x.status);
`, 5000)
	if err != nil || !strings.Contains(text, "[\"first\",\"second\",\"rejected\"]") ||
		!strings.Contains(text, "[\"mcp__some_tool\"]") || !strings.Contains(text, "mcp__some_tool(args: { value: string; }): Promise<") || calls.Load() != 2 {
		t.Fatalf("script output %q, calls %d, error %v", text, calls.Load(), err)
	}
}

func TestSandboxHasOnlyCatalogCapabilities(t *testing.T) {
	tool := newTool(t)
	text, err := runScript(t, tool, `
const names = ["process", "require", "Buffer", "fetch", "std", "os", "setTimeout", "WebAssembly"];
text(names.map(n => typeof globalThis[n]));
text(Object.keys(tools));
try { await import("node:fs"); } catch (e) { text("module denied"); }
`, 5000)
	if err != nil || strings.Count(text, "undefined") != 8 || !strings.Contains(text, "[]") || !strings.Contains(text, "module denied") {
		t.Fatalf("script output %q, error %v", text, err)
	}
}

func TestDiscoveryCatalogBudget(t *testing.T) {
	tools := []agent.Tool{
		declaredTool{spec: agent.ToolSpec{Name: "inlined", Description: strings.Repeat("x", 8000)}},
		declaredTool{spec: agent.ToolSpec{Name: "omitted", Description: strings.Repeat("y", 8000)}},
		declaredTool{spec: agent.ToolSpec{Name: "remote", Namespace: "docs", CodemodeDeferred: true}},
	}
	tool := newTool(t, tools...)
	_, inline, ok := strings.Cut(tool.Spec().Description, "Nested tools:\n\n")
	if !ok || len(inline) > 12_000 || !strings.Contains(inline, "inlined(args:") ||
		strings.Contains(inline, "omitted(args:") || strings.Contains(inline, "remote(args:") {
		t.Fatalf("inline catalog did not stay within its budget (length %d)", len(inline))
	}
	output, err := runScript(t, tool, `
const remote = await describeNamespace("docs");
const omitted = await describeTool("omitted");
const [found] = await searchTools("remote", {namespace: "docs"});
const errors = await Promise.allSettled([searchTools(1), searchTools("remote", {limit: 0}), describeTool(null)]);
return [remote.tools, omitted.includes("omitted(args:"), found.name, errors.map(result => result.status)];
`, 5000)
	if err != nil || !strings.Contains(output, `[["remote"],true,"remote",["rejected","rejected","rejected"]]`) {
		t.Fatalf("discovery output %q, error %v", output, err)
	}
}

func TestSandboxDeadlineAndMemory(t *testing.T) {
	tool := newTool(t)
	for _, code := range []string{`while (true) {}`, `while (true) await null;`} {
		_, err := runScript(t, tool, code, 50)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("script did not time out: %v", err)
		}
	}
	_, err := runScript(t, tool, `
const memory = [];
for (let i = 0; i < 128; i++) memory.push(new ArrayBuffer(1024 * 1024));
return memory.length;
`, 3000)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("memory limit did not stop allocation: %v", err)
	}
	if text, err := runScript(t, tool, "return 42", 5000); err != nil || !strings.Contains(text, "42") {
		t.Fatalf("sandbox after termination: %q, %v", text, err)
	}
}

func TestScriptCancellationReachesNestedCall(t *testing.T) {
	stopped := make(chan error, 1)
	tool := newTool(t, testTool{"wait", func(ctx context.Context, _ json.RawMessage) ([]agent.Block, error) {
		<-ctx.Done()
		stopped <- ctx.Err()
		return nil, ctx.Err()
	}})
	_, err := runScript(t, tool, `await tools.wait({value: "x"});`, 100)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "Verify their outcomes") {
		t.Fatalf("unexpected interruption: %v", err)
	}
	select {
	case err := <-stopped:
		if err == nil {
			t.Fatal("nested tool never observed cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("nested tool did not stop")
	}
}
