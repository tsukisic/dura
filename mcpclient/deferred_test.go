package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
)

type deferredFixture struct {
	server, remote, fullName string
	description              string
	schema                   json.RawMessage
	readOnly                 bool
	execute                  func(context.Context, json.RawMessage, func(string)) ([]agent.Block, error)
}

func deferredTool(server, remote string, readOnly bool) *deferredFixture {
	return &deferredFixture{
		server: server, remote: remote, fullName: server + "__" + remote,
		schema: json.RawMessage(`{"type":"object"}`), readOnly: readOnly,
	}
}

func (f *deferredFixture) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: f.fullName, Description: f.description, Parameters: f.schema}
}

func (f *deferredFixture) Execute(ctx context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error) {
	if f.execute != nil {
		return f.execute(ctx, args, progress)
	}
	return []agent.Block{{Type: "text", Text: f.fullName + ":" + string(args)}}, nil
}

func (f *deferredFixture) IsReadOnly() bool   { return f.readOnly }
func (f *deferredFixture) RemoteName() string { return f.remote }
func (f *deferredFixture) ServerName() string { return f.server }

// Embed only the execution and remote identity interfaces to omit IsReadOnly.
type undeclaredRemote struct {
	agent.Tool
	RemoteToolInfo
}

func deferredToolNames(tools []agent.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Spec().Name)
	}
	return names
}

func TestPartitionAndApplyDeferredProxyThresholds(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var tools []agent.Tool
	for i := 9; i >= 1; i-- {
		tools = append(tools, deferredTool("count", fmt.Sprint(i), true))
		if i <= 8 {
			tools = append(tools, deferredTool("eager", fmt.Sprint(i), true))
		}
	}
	for _, name := range []string{"b", "a"} {
		heavy := deferredTool("bytes", name, true)
		heavy.schema = json.RawMessage(fmt.Sprintf(`{"type":"object","description":%q}`, strings.Repeat("x", 4500)))
		tools = append(tools, heavy)
	}
	legacy := deferredTool("", "legacy", true)
	legacy.fullName = "legacy"
	legacy.description = strings.Repeat("x", 9*1024)
	tools = append(tools, nil, legacy)
	eager, folded := PartitionDeferredTools(tools, DeferredOptions{})
	wantEager := []string{"eager__8", "eager__7", "eager__6", "eager__5", "eager__4", "eager__3", "eager__2", "eager__1", "legacy"}
	wantFolded := []string{"bytes__a", "bytes__b", "count__1", "count__2", "count__3", "count__4", "count__5", "count__6", "count__7", "count__8", "count__9"}
	if got := deferredToolNames(eager); !slices.Equal(got, wantEager) {
		t.Fatalf("eager = %v, want %v", got, wantEager)
	}
	if got := deferredToolNames(folded); !slices.Equal(got, wantFolded) {
		t.Fatalf("deferred = %v, want %v", got, wantFolded)
	}
	got := deferredToolNames(ApplyDeferredProxy(tools, false, DeferredOptions{}))
	if want := append(wantEager, DeferredToolNames()...); !slices.Equal(got, want) {
		t.Fatalf("proxy catalog = %v, want %v", got, want)
	}
}

func TestDeferredCallResolution(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	update, colliding := deferredTool("ops", "update", true), deferredTool("ops", "x_update", true)
	update.fullName, colliding.fullName = "x_update", "x_x_update"
	status, duplicate := deferredTool("ops", "status", true), deferredTool("other", "status", true)
	ping := deferredTool("other", "ping", true)
	proxy := ApplyDeferredProxy([]agent.Tool{update, colliding, status, duplicate, ping}, false, DeferredOptions{MaxEagerTools: 1})
	call := proxy[1].(deferredCallTool)
	for _, tc := range []struct {
		args, result, err string
		aliases           []string
	}{
		{args: `{"tool":"update"}`, result: "x_update:{}", aliases: []string{"x_update", "update", "ops__update"}},
		{args: `{"server":"ops","tool":"update"}`, result: "x_update:{}", aliases: []string{"x_update", "update", "ops__update"}},
		{args: `{"tool":"x_x_update"}`, result: "x_x_update:{}", aliases: []string{"x_x_update", "x_update", "ops__x_update"}},
		{args: `{"server":"ops","tool":"ops__update"}`, result: "x_update:{}", aliases: []string{"x_update", "update", "ops__update"}},
		{args: `{"server":"ops","tool":"status"}`, result: "ops__status:{}", aliases: []string{"ops__status", "status"}},
		{args: `{"tool":"other__status"}`, result: "other__status:{}", aliases: []string{"other__status", "status"}},
		{args: `{"tool":"status"}`, err: "ambiguous"},
		{args: `{"tool":"x_update"}`, err: "ambiguous"},
		{args: `{"server":"ops","tool":"x_update"}`, err: "ambiguous"},
		{args: `{"server":"ops","tool":"other__status"}`, err: "unknown deferred tool"},
		{args: `{"server":"missing","tool":"update"}`, err: "unknown deferred MCP server"},
		{args: `{}`, err: "required"},
		{args: `{"tool":"update","arguments":[]}`, err: "JSON object"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			args := json.RawMessage(tc.args)
			blocks, err := call.Execute(t.Context(), args, nil)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("Execute error = %v, want %q", err, tc.err)
				}
				return
			}
			if err != nil || len(blocks) != 1 || blocks[0].Text != tc.result {
				t.Fatalf("Execute = %v, %v, want %q", blocks, err, tc.result)
			}
			if got := call.HookTargetAliases(args); !slices.Equal(got, tc.aliases) {
				t.Fatalf("aliases = %v, want %v", got, tc.aliases)
			}
		})
	}
}

func TestDeferredCallForwardsContextProgressAndResult(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	target := deferredTool("srv", "target", false)
	remoteErr := &agent.ToolResultError{Message: "remote error"}
	target.execute = func(callCtx context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error) {
		if callCtx != ctx || string(args) != `{"q":1}` {
			t.Fatalf("delegated context or arguments changed: %s", args)
		}
		progress("fetching")
		return []agent.Block{{Type: "text", Text: "remote error"}}, remoteErr
	}
	call := ApplyDeferredProxy([]agent.Tool{target}, false, DeferredOptions{MaxEagerSchemaBytes: 1})[1]
	args := json.RawMessage(`{"tool":"target","arguments":{"q":1}}`)
	var updates []string
	blocks, err := call.Execute(ctx, args, func(s string) { updates = append(updates, s) })
	if !errors.Is(err, remoteErr) || len(blocks) != 1 || blocks[0].Text != "remote error" || !slices.Equal(updates, []string{"fetching"}) {
		t.Fatalf("Execute = %v, %v, progress %v", blocks, err, updates)
	}
	cancel()
	if _, err := call.Execute(ctx, args, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Execute = %v", err)
	}
}

func TestDeferredProxyReadOnlyDefenseInDepth(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	read := deferredTool("large", "read", true)
	write := deferredTool("large", "write", false)
	unknown := deferredTool("large", "unknown", true)
	opts := DeferredOptions{MaxEagerTools: 1}
	tools := []agent.Tool{
		read, write, undeclaredRemote{unknown, unknown},
		deferredTool("eager_read", "read", true), deferredTool("eager_write", "write", false),
	}
	ro := ApplyDeferredProxy(tools, true, opts)
	if got, want := deferredToolNames(ro), append([]string{"eager_read__read"}, DeferredToolNames()...); !slices.Equal(got, want) {
		t.Fatalf("read-only proxy = %v, want %v", got, want)
	}
	result := searchDeferred(t, ro[1], "{}")
	if result.Returned != 1 || result.Tools[0].Tool != "read" || !result.Tools[0].ReadOnly {
		t.Fatalf("unexpected read-only discovery: %+v", result)
	}
	if got := FilterReadOnlyTools(ApplyDeferredProxy(tools, false, opts)); len(got) != 1 || got[0] != tools[3] {
		t.Fatalf("writable proxy survived read-only filtering: %v", deferredToolNames(got))
	}
	if got := ApplyDeferredProxy(tools[1:3], true, opts); len(got) > 0 {
		t.Fatalf("catalog with no read-only tools = %v", deferredToolNames(got))
	}

	// Revoke a declaration after construction. Inject a missing declaration
	// directly to cover execution-time defense independent of partitioning.
	read.readOnly = false
	unfiltered := deferredCallTool{reg: newDeferredRegistry([]agent.Tool{undeclaredRemote{unknown, unknown}}), readOnly: true}
	for _, tc := range []struct {
		call agent.Tool
		args string
	}{
		{ro[2], `{"tool":"read"}`},
		{unfiltered, `{"tool":"unknown"}`},
	} {
		if _, err := tc.call.Execute(t.Context(), json.RawMessage(tc.args), nil); err == nil || !strings.Contains(err.Error(), "blocked in read-only mode") {
			t.Fatalf("Execute(%s) = %v, want read-only rejection", tc.args, err)
		}
	}
}

type searchResponse struct {
	TotalMatches int
	Returned     int
	Truncated    bool
	Tools        []deferredSearchToolHit
}

func searchDeferred(t *testing.T, tool agent.Tool, args string) searchResponse {
	t.Helper()
	blocks, err := tool.Execute(t.Context(), json.RawMessage(args), nil)
	if err != nil || len(blocks) != 1 {
		t.Fatalf("search = %d blocks, %v", len(blocks), err)
	}
	raw := blocks[0].Text
	if len(raw) > 32*1024 {
		t.Fatalf("search response is %d bytes, exceeds 32 KiB", len(raw))
	}
	var result searchResponse
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatalf("decode search: %v", err)
	}
	if result.Returned != len(result.Tools) {
		t.Fatalf("returned = %d with %d items", result.Returned, len(result.Tools))
	}
	return result
}

func TestDeferredSearchOrderingAndLimit(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var tools []agent.Tool
	for i := 29; i >= 1; i-- {
		tool := deferredTool("srv", fmt.Sprintf("item_%02d", i), true)
		tool.description = "general metadata for target"
		tools = append(tools, tool)
	}
	tools = append(tools, deferredTool("srv", "get_target", true), deferredTool("srv", "target", true))
	search := ApplyDeferredProxy(tools, false, DeferredOptions{})[0]
	for _, tc := range []struct {
		args, first string
		total, size int
	}{
		{`{}`, "get_target", 31, 10},
		{`{"limit":999}`, "get_target", 31, 25},
		{`{"server":"SRV","query":" TARGET ","limit":2}`, "target", 31, 2},
		{`{"query":"general metadata"}`, "item_01", 29, 10},
		{`{"server":"missing"}`, "", 0, 0},
	} {
		t.Run(tc.args, func(t *testing.T) {
			result := searchDeferred(t, search, tc.args)
			if result.TotalMatches != tc.total || result.Returned != tc.size || result.Truncated != (tc.total > tc.size) {
				t.Fatalf("unexpected result counts: %+v", result)
			}
			if tc.size > 0 && result.Tools[0].Tool != tc.first {
				t.Fatalf("first tool = %q, want %q", result.Tools[0].Tool, tc.first)
			}
		})
	}
}

func TestDeferredSearchSerializedBudget(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct {
		name, description, schemaPad string
		tools, returned              int
		truncated, omitted           bool
	}{
		{name: "complete_items", schemaPad: strings.Repeat("x", 6*1024), tools: 10, returned: 5, truncated: true},
		{name: "encoded_description", description: strings.Repeat("<", 8*1024), tools: 1, returned: 1, truncated: true},
		{name: "oversized_schema", description: "short", schemaPad: strings.Repeat("x", 48*1024), tools: 1, returned: 1, truncated: true, omitted: true},
		{name: "within_budget", description: "short", tools: 1, returned: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"object","description":%q}`, tc.schemaPad)
			var tools []agent.Tool
			for i := range tc.tools {
				tool := deferredTool("srv", fmt.Sprint(i), true)
				tool.description, tool.schema = tc.description, json.RawMessage(schema)
				tools = append(tools, tool)
			}
			search := ApplyDeferredProxy(tools, false, DeferredOptions{MaxEagerSchemaBytes: 1})[0]
			result := searchDeferred(t, search, `{"limit":25}`)
			if result.TotalMatches != tc.tools || result.Returned != tc.returned || result.Truncated != tc.truncated {
				t.Fatalf("matches = %d, returned = %d, truncated = %v", result.TotalMatches, result.Returned, result.Truncated)
			}
			for i, hit := range result.Tools {
				if hit.Tool != fmt.Sprint(i) || hit.SchemaOmitted != tc.omitted {
					t.Fatalf("hit %d = %q, schemaOmitted = %v", i, hit.Tool, hit.SchemaOmitted)
				}
				if tc.omitted {
					if len(hit.InputSchema) != 0 || !strings.Contains(hit.Note, "inputSchema exceeded") {
						t.Fatal("oversized schema must be absent and explicitly marked")
					}
				} else if string(hit.InputSchema) != schema {
					t.Fatal("included inputSchema changed")
				}
			}
			if tc.tools == 1 && tc.truncated && result.Tools[0].Description != "" {
				t.Fatal("oversized first hit should omit its description")
			}
		})
	}
}

func TestWithDeferredCatalogReplacesInheritedBlock(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const inherited = "Keep this.\n\n<deferred_mcp_tools>\n- parent: private\n</deferred_mcp_tools>\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>.\n\nKeep this too."
	tool := deferredTool("child", "visible", true)
	proxy := ApplyDeferredProxy([]agent.Tool{tool}, true, DeferredOptions{MaxEagerSchemaBytes: 1})
	prompt := WithDeferredCatalog(inherited, proxy)
	wantBlock := "<deferred_mcp_tools>\n- child: visible\n</deferred_mcp_tools>"
	if strings.Count(prompt, "<deferred_mcp_tools>") != 1 || !strings.Contains(prompt, wantBlock) ||
		strings.Contains(prompt, "private") || !strings.Contains(prompt, "Keep this too.") {
		t.Fatalf("unexpected catalog replacement: %q", prompt)
	}
	if strings.Contains(WithDeferredCatalog(prompt, nil), "<deferred_mcp_tools>") {
		t.Fatal("catalog survived an empty effective tool set")
	}

	// Unclosed tag must not truncate trailing rules even when tools is nil.
	const unclosed = "Intro\n<deferred_mcp_tools>\nExample\nMust keep trailing rules."
	if got := WithDeferredCatalog(unclosed, nil); got != unclosed {
		t.Fatalf("unclosed tag truncated prompt: got %q, want %q", got, unclosed)
	}
	if got := WithDeferredCatalog(unclosed, proxy); !strings.Contains(got, "Must keep trailing rules.") || !strings.Contains(got, wantBlock) {
		t.Fatalf("unclosed tag with proxy lost trailing rules or catalog: %q", got)
	}

	// Non-catalog prose block must remain intact.
	const prose = "Intro\n<deferred_mcp_tools>\nExample description only\n</deferred_mcp_tools>\nTrailing rule."
	if got := WithDeferredCatalog(prose, nil); got != prose {
		t.Fatalf("non-catalog prose altered: got %q, want %q", got, prose)
	}

	// CRLF and multiple generated blocks must all be replaced cleanly while preserving trailing rules.
	const multiCRLF = "Start\r\n\r\n<deferred_mcp_tools>\r\n- p1: secret1\r\n</deferred_mcp_tools>\r\n" +
		deferredCatalogHintText + "\r\n\r\nMiddle\r\n<deferred_mcp_tools>\r\n- p2: secret2\r\n</deferred_mcp_tools>\r\n\r\nEnd rules."
	stripped := WithDeferredCatalog(multiCRLF, nil)
	if strings.Contains(stripped, "secret1") || strings.Contains(stripped, "secret2") ||
		!strings.Contains(stripped, "Start") || !strings.Contains(stripped, "Middle") || !strings.Contains(stripped, "End rules.") {
		t.Fatalf("CRLF/multi-block strip failed: %q", stripped)
	}
	replaced := WithDeferredCatalog(multiCRLF, proxy)
	if strings.Count(replaced, "<deferred_mcp_tools>") != 1 || !strings.Contains(replaced, wantBlock) || !strings.Contains(replaced, "End rules.") {
		t.Fatalf("CRLF/multi-block replace failed: %q", replaced)
	}
}
