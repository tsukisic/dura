package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

type stubDeferredTool struct {
	server      string
	remote      string
	fullName    string
	description string
	schema      json.RawMessage
	readOnly    bool
	roFlag      *atomic.Bool
	hasInfo     bool
	execFn      func(ctx context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error)
}

func newStubRemoteTool(server, remote, desc string, readOnly bool) *stubDeferredTool {
	return &stubDeferredTool{
		server:      server,
		remote:      remote,
		fullName:    server + "__" + remote,
		description: desc,
		schema:      json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
		readOnly:    readOnly,
		hasInfo:     true,
	}
}

func (s *stubDeferredTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        s.fullName,
		Description: s.description,
		Parameters:  s.schema,
	}
}

func (s *stubDeferredTool) Execute(ctx context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error) {
	if s.execFn != nil {
		return s.execFn(ctx, args, progress)
	}
	return []agent.Block{{Type: "text", Text: s.fullName + ":" + string(args)}}, nil
}

func (s *stubDeferredTool) IsReadOnly() bool {
	if s.roFlag != nil {
		return s.roFlag.Load()
	}
	return s.readOnly
}

func (s *stubDeferredTool) RemoteName() string { return s.remote }
func (s *stubDeferredTool) ServerName() string { return s.server }

type stubLegacyTool struct {
	name     string
	readOnly bool
}

func (s *stubLegacyTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        s.name,
		Description: "legacy tool without RemoteToolInfo",
		Parameters:  json.RawMessage(`{"type":"object","properties":{}}`),
	}
}

func (s *stubLegacyTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: s.name}}, nil
}

func (s *stubLegacyTool) IsReadOnly() bool { return s.readOnly }

func findToolByName(tools []agent.Tool, name string) agent.Tool {
	for _, tl := range tools {
		if tl != nil && tl.Spec().Name == name {
			return tl
		}
	}
	return nil
}

func TestPartitionAndApplyDeferredProxyThresholds(t *testing.T) {
	// 1. Small server (<= 8 tools & <= 8 KiB) stays 100% Eager in original order.
	var small8 []agent.Tool
	for i := 1; i <= DefaultDeferredMaxEagerTools; i++ {
		small8 = append(small8, newStubRemoteTool("small", fmt.Sprintf("tool_%02d", i), "short", true))
	}
	eager, deferred := PartitionDeferredTools(small8, DeferredOptions{})
	if len(eager) != DefaultDeferredMaxEagerTools || len(deferred) != 0 {
		t.Fatalf("8-tool small server should stay eager: eager=%d deferred=%d", len(eager), len(deferred))
	}
	for i := range small8 {
		if eager[i] != small8[i] {
			t.Fatalf("eager[%d] identity/order changed", i)
		}
	}
	applied := ApplyDeferredProxy(small8, false, DeferredOptions{})
	if len(applied) != DefaultDeferredMaxEagerTools || findToolByName(applied, DeferredToolSearchName) != nil {
		t.Fatalf("small server should not emit meta-tools: len=%d", len(applied))
	}

	// 2. Large server (> 8 tools) folds cleanly into mcp_tool_search + mcp_tool_call.
	var large9 []agent.Tool
	for i := 9; i >= 1; i-- {
		large9 = append(large9, newStubRemoteTool("github", fmt.Sprintf("op_%02d", i), "github op", i%2 == 0))
	}
	eager, deferred = PartitionDeferredTools(large9, DeferredOptions{})
	if len(eager) != 0 || len(deferred) != 9 {
		t.Fatalf("9-tool server should fold into deferred: eager=%d deferred=%d", len(eager), len(deferred))
	}
	// Verify deterministic sorted order in deferred regardless of reverse input order.
	if deferred[0].Spec().Name != "github__op_01" || deferred[8].Spec().Name != "github__op_09" {
		t.Fatalf("deferred order not deterministically sorted: first=%q last=%q", deferred[0].Spec().Name, deferred[8].Spec().Name)
	}
	applied = ApplyDeferredProxy(large9, false, DeferredOptions{})
	if len(applied) != 2 || applied[0].Spec().Name != DeferredToolSearchName || applied[1].Spec().Name != DeferredToolCallName {
		t.Fatalf("large server should expose only [mcp_tool_search, mcp_tool_call], got %d tools", len(applied))
	}

	// 3. Schema byte threshold (> 8 KiB) folds even a 2-tool server.
	bigSchema := json.RawMessage(fmt.Sprintf(`{"type":"object","properties":{"payload":{"type":"string","description":%q}}}`, strings.Repeat("x", 4500)))
	t1 := newStubRemoteTool("heavy", "first", "heavy schema 1", true)
	t1.schema = bigSchema
	t2 := newStubRemoteTool("heavy", "second", "heavy schema 2", true)
	t2.schema = bigSchema
	eager, deferred = PartitionDeferredTools([]agent.Tool{t1, t2}, DeferredOptions{})
	if len(eager) != 0 || len(deferred) != 2 {
		t.Fatalf("2-tool >8KiB server should fold into deferred: eager=%d deferred=%d", len(eager), len(deferred))
	}

	// 4. Mixed small + large + unnamed/legacy tools.
	legacyNoInfo := &stubLegacyTool{name: "legacy_search", readOnly: true}
	emptyServer := newStubRemoteTool("", "unscoped", "legacy empty server", true)
	emptyServer.fullName = "unscoped"
	mixed := append([]agent.Tool{legacyNoInfo, emptyServer}, small8[:3]...)
	mixed = append(mixed, large9...)
	mixedOut := ApplyDeferredProxy(mixed, false, DeferredOptions{})
	// Expected: legacyNoInfo, emptyServer, 3 small tools, mcp_tool_search, mcp_tool_call (7 total).
	if len(mixedOut) != 7 {
		t.Fatalf("mixed catalog len = %d, want 7", len(mixedOut))
	}
	if mixedOut[0] != legacyNoInfo || mixedOut[1] != emptyServer || mixedOut[2] != small8[0] {
		t.Fatalf("mixed catalog altered eager tool identities/order")
	}
	if mixedOut[5].Spec().Name != DeferredToolSearchName || mixedOut[6].Spec().Name != DeferredToolCallName {
		t.Fatalf("mixed catalog missing trailing meta-tools: %q, %q", mixedOut[5].Spec().Name, mixedOut[6].Spec().Name)
	}
}

func TestDeferredSearchToolQueryLimitAndOrdering(t *testing.T) {
	ctx := context.Background()
	var tools []agent.Tool
	// Create 30 tools across two servers ("alpha" and "beta") to test limit cap (25), default (10), and matching.
	for i := 1; i <= 15; i++ {
		tools = append(tools, newStubRemoteTool("beta", fmt.Sprintf("item_%02d", i), "beta general tool", true))
		tools = append(tools, newStubRemoteTool("alpha", fmt.Sprintf("rec_%02d", i), "alpha record helper", i%2 == 0))
	}
	special := newStubRemoteTool("alpha", "get_issue", "Fetch a GitHub issue with comments", true)
	special.schema = json.RawMessage(`{"type":"object","properties":{"number":{"type":"integer"}},"required":["number"]}`)
	tools = append(tools, special)

	proxied := ApplyDeferredProxy(tools, false, DeferredOptions{})
	searchTool := findToolByName(proxied, DeferredToolSearchName)
	if searchTool == nil {
		t.Fatal("missing mcp_tool_search")
	}

	// Default limit (10) with empty query returns deterministic sorted order (alpha before beta).
	blocks, err := searchTool.Execute(ctx, nil, nil)
	if err != nil || len(blocks) != 1 {
		t.Fatalf("empty search failed: blocks=%+v err=%v", blocks, err)
	}
	var res deferredSearchResult
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatalf("decode search result: %v", err)
	}
	if res.TotalMatches != 31 || res.Returned != 10 || !res.Truncated {
		t.Fatalf("default limit result mismatch: total=%d returned=%d truncated=%v", res.TotalMatches, res.Returned, res.Truncated)
	}
	if res.Tools[0].Server != "alpha" || res.Tools[0].Tool != "get_issue" {
		t.Fatalf("expected deterministic first tool alpha/get_issue, got %s/%s", res.Tools[0].Server, res.Tools[0].Tool)
	}

	// Limit capped at maxDeferredSearchLimit (25).
	blocks, err = searchTool.Execute(ctx, json.RawMessage(`{"limit":100}`), nil)
	if err != nil {
		t.Fatalf("capped search failed: %v", err)
	}
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatal(err)
	}
	if res.Returned != 25 || !res.Truncated {
		t.Fatalf("expected limit capped at 25, got returned=%d truncated=%v", res.Returned, res.Truncated)
	}

	// Multi-token case-insensitive search across server, name, and description + full schema return.
	blocks, err = searchTool.Execute(ctx, json.RawMessage(`{"server":"ALPHA","query":"GITHUB COMMENTS"}`), nil)
	if err != nil {
		t.Fatalf("query search failed: %v", err)
	}
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatal(err)
	}
	if res.TotalMatches != 1 || len(res.Tools) != 1 {
		t.Fatalf("expected 1 match, got %+v", res)
	}
	hit := res.Tools[0]
	if hit.Name != "alpha__get_issue" || hit.Server != "alpha" || hit.Tool != "get_issue" || !hit.ReadOnly {
		t.Fatalf("unexpected hit metadata: %+v", hit)
	}
	if string(hit.InputSchema) != `{"type":"object","properties":{"number":{"type":"integer"}},"required":["number"]}` {
		t.Fatalf("unexpected inputSchema: %s", hit.InputSchema)
	}

	// Invalid JSON arguments fail cleanly.
	if _, err := searchTool.Execute(ctx, json.RawMessage(`{invalid`), nil); err == nil {
		t.Fatal("expected error for invalid JSON args")
	}
}

func TestDeferredCallToolExecutionAndValidation(t *testing.T) {
	ctx := context.Background()
	var (
		gotArgs     string
		gotProgress []string
	)
	target := newStubRemoteTool("github", "list_issues", "List issues", true)
	target.execFn = func(_ context.Context, args json.RawMessage, progress func(string)) ([]agent.Block, error) {
		gotArgs = string(args)
		if progress != nil {
			progress("fetching")
		}
		return []agent.Block{{Type: "text", Text: "issues-ok"}}, nil
	}
	sharedA := newStubRemoteTool("github", "status", "GitHub status", true)
	sharedB := newStubRemoteTool("linear", "status", "Linear status", true)
	linearExtra := newStubRemoteTool("linear", "list_teams", "Linear teams", true)
	errTool := newStubRemoteTool("github", "boom", "Returns tool result error", false)
	errTool.execFn = func(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
		return []agent.Block{{Type: "text", Text: "remote boom"}}, &agent.ToolResultError{Message: "remote boom"}
	}

	tools := []agent.Tool{target, sharedA, sharedB, linearExtra, errTool}
	proxied := ApplyDeferredProxy(tools, false, DeferredOptions{MaxEagerTools: 1})
	callTool := findToolByName(proxied, DeferredToolCallName)
	if callTool == nil {
		t.Fatal("missing mcp_tool_call")
	}

	// 1. Standard {server, tool, arguments} forwards args and progress callback.
	blocks, err := callTool.Execute(ctx, json.RawMessage(`{"server":"github","tool":"list_issues","arguments":{"state":"open"}}`), func(p string) {
		gotProgress = append(gotProgress, p)
	})
	if err != nil || len(blocks) != 1 || blocks[0].Text != "issues-ok" {
		t.Fatalf("call failed: blocks=%+v err=%v", blocks, err)
	}
	if gotArgs != `{"state":"open"}` || !slices.Equal(gotProgress, []string{"fetching"}) {
		t.Fatalf("args/progress forwarding mismatch: args=%q progress=%v", gotArgs, gotProgress)
	}

	// 2. Omitted arguments default to {}.
	gotArgs = ""
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"github","tool":"list_issues"}`), nil); err != nil {
		t.Fatalf("omitted arguments call failed: %v", err)
	}
	if gotArgs != "{}" {
		t.Fatalf("expected omitted arguments to default to {}, got %q", gotArgs)
	}

	// 3. Full <server>__<remote> works both with and without explicit server.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"tool":"github__list_issues","arguments":{"a":1}}`), nil); err != nil {
		t.Fatalf("full name without server failed: %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"github","tool":"github__list_issues"}`), nil); err != nil {
		t.Fatalf("full name with matching server failed: %v", err)
	}

	// 4. Unambiguous bare remote name works without server; ambiguous bare remote fails clearly.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"tool":"list_issues"}`), nil); err != nil {
		t.Fatalf("unambiguous bare name failed: %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"tool":"status"}`), nil); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguity error for shared bare name, got %v", err)
	}
	// Disambiguating with server succeeds.
	if blocks, err := callTool.Execute(ctx, json.RawMessage(`{"server":"linear","tool":"status"}`), nil); err != nil || blocks[0].Text != "linear__status:{}" {
		t.Fatalf("disambiguated call failed: blocks=%+v err=%v", blocks, err)
	}

	// 5. Mismatched server + full name rejected.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"linear","tool":"github__list_issues"}`), nil); err == nil {
		t.Fatal("expected error when server disagrees with full tool name")
	}

	// 6. Unknown server / unknown tool / empty tool errors.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"nope","tool":"list_issues"}`), nil); err == nil || !strings.Contains(err.Error(), "unknown deferred MCP server") {
		t.Fatalf("expected unknown server error, got %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"github","tool":"nope"}`), nil); err == nil || !strings.Contains(err.Error(), "unknown deferred tool") {
		t.Fatalf("expected unknown tool error, got %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{}`), nil); err == nil {
		t.Fatal("expected error for missing tool")
	}

	// 7. Non-object arguments validation.
	for _, bad := range []string{
		`{"server":"github","tool":"list_issues","arguments":[1,2]}`,
		`{"server":"github","tool":"list_issues","arguments":"str"}`,
		`{"server":"github","tool":"list_issues","arguments":42}`,
		`{"server":"github","tool":"list_issues","arguments":true}`,
	} {
		if _, err := callTool.Execute(ctx, json.RawMessage(bad), nil); err == nil || !strings.Contains(err.Error(), "JSON object") {
			t.Fatalf("expected JSON object validation error for %s, got %v", bad, err)
		}
	}

	// 8. Remote ToolResultError is preserved verbatim.
	blocks, err = callTool.Execute(ctx, json.RawMessage(`{"server":"github","tool":"boom"}`), nil)
	var toolErr *agent.ToolResultError
	if !errors.As(err, &toolErr) || toolErr.Message != "remote boom" || len(blocks) != 1 {
		t.Fatalf("expected ToolResultError passthrough, got blocks=%+v err=%v", blocks, err)
	}
}

func TestDeferredProxyReadOnlyDefenseInDepth(t *testing.T) {
	ctx := context.Background()

	// Case A: Large server with 0 read-only tools -> read-only mode omits BOTH meta-tools.
	var writableOnly []agent.Tool
	for i := 1; i <= 10; i++ {
		writableOnly = append(writableOnly, newStubRemoteTool("mut", fmt.Sprintf("write_%02d", i), "mutates state", false))
	}
	roEmpty := ApplyDeferredProxy(writableOnly, true, DeferredOptions{})
	if len(roEmpty) != 0 {
		t.Fatalf("expected 0 tools when no read-only deferred tools remain, got %d", len(roEmpty))
	}

	// Case B: Mixed read-only + writable large server in read-only mode.
	var mixed []agent.Tool
	var rwCalled atomic.Bool
	for i := 1; i <= 8; i++ {
		w := newStubRemoteTool("srv", fmt.Sprintf("mutate_%02d", i), "mutating op", false)
		w.execFn = func(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
			rwCalled.Store(true)
			return nil, nil
		}
		mixed = append(mixed, w)
	}
	roFlag := &atomic.Bool{}
	roFlag.Store(true)
	roDynamic := newStubRemoteTool("srv", "read_dynamic", "read-only initially", true)
	roDynamic.roFlag = roFlag
	var dynamicCalled atomic.Bool
	roDynamic.execFn = func(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
		dynamicCalled.Store(true)
		return []agent.Block{{Type: "text", Text: "ro-ok"}}, nil
	}
	mixed = append(mixed, roDynamic, newStubRemoteTool("srv", "read_static", "static read-only", true))

	roProxied := ApplyDeferredProxy(mixed, true, DeferredOptions{})
	if len(roProxied) != 2 {
		t.Fatalf("expected [mcp_tool_search, mcp_tool_call], got %d tools", len(roProxied))
	}
	searchTool := findToolByName(roProxied, DeferredToolSearchName)
	callTool := findToolByName(roProxied, DeferredToolCallName)

	// Search returns ONLY read-only tools; mutating tools are completely invisible.
	blocks, err := searchTool.Execute(ctx, json.RawMessage(`{"query":"mutate"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	var res deferredSearchResult
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatal(err)
	}
	if res.TotalMatches != 0 {
		t.Fatalf("read-only search leaked writable tools: %+v", res)
	}

	// DeferredCatalog and formatted block contain ONLY read-only tool names.
	catalogBlock := FormatDeferredCatalogBlock(roProxied)
	if !strings.Contains(catalogBlock, "read_dynamic") || !strings.Contains(catalogBlock, "read_static") || strings.Contains(catalogBlock, "mutate_") {
		t.Fatalf("read-only catalog block leaked writable tools:\n%s", catalogBlock)
	}

	// Calling a writable tool fails at catalog lookup.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"srv","tool":"mutate_01"}`), nil); err == nil {
		t.Fatal("expected read-only mcp_tool_call to reject writable tool")
	}
	if rwCalled.Load() {
		t.Fatal("writable target Execute was invoked in read-only mode")
	}

	// Calling a read-only tool succeeds while IsReadOnly() == true.
	if blocks, err := callTool.Execute(ctx, json.RawMessage(`{"server":"srv","tool":"read_dynamic"}`), nil); err != nil || blocks[0].Text != "ro-ok" {
		t.Fatalf("expected read-only tool to execute, got blocks=%+v err=%v", blocks, err)
	}

	// Defense-in-depth runtime check: if target flips IsReadOnly() to false after registration, Execute MUST block it!
	dynamicCalled.Store(false)
	roFlag.Store(false)
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"srv","tool":"read_dynamic"}`), nil); err == nil || !strings.Contains(err.Error(), "not read-only") {
		t.Fatalf("expected runtime defense-in-depth read-only block, got %v", err)
	}
	if dynamicCalled.Load() {
		t.Fatal("target Execute ran despite runtime IsReadOnly() == false")
	}

	// Case C: FilterReadOnlyTools rejects writable mcp_tool_call and accepts read-only mcp_tool_call.
	rwProxied := ApplyDeferredProxy(mixed, false, DeferredOptions{})
	rwCall := findToolByName(rwProxied, DeferredToolCallName)
	if rwCall.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("writable mcp_tool_call must report IsReadOnly() == false")
	}
	if !callTool.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("read-only mcp_tool_call must report IsReadOnly() == true")
	}
	filteredRW := FilterReadOnlyTools(rwProxied)
	if findToolByName(filteredRW, DeferredToolCallName) != nil {
		t.Fatal("FilterReadOnlyTools leaked writable mcp_tool_call")
	}
	filteredRO := FilterReadOnlyTools(roProxied)
	if findToolByName(filteredRO, DeferredToolCallName) == nil || findToolByName(filteredRO, DeferredToolSearchName) == nil {
		t.Fatal("FilterReadOnlyTools dropped read-only proxy tools")
	}
}

func TestDeferredProxyReplayPolicyAndDurableToolVersion(t *testing.T) {
	var tools []agent.Tool
	for i := 1; i <= 10; i++ {
		tools = append(tools, newStubRemoteTool("srv", fmt.Sprintf("op_%02d", i), "op", true))
	}

	type versioned interface{ DurableToolVersion() string }

	rwProxied := ApplyDeferredProxy(tools, false, DeferredOptions{})
	roProxied := ApplyDeferredProxy(tools, true, DeferredOptions{})

	rwSearch := findToolByName(rwProxied, DeferredToolSearchName)
	roSearch := findToolByName(roProxied, DeferredToolSearchName)
	rwCall := findToolByName(rwProxied, DeferredToolCallName)
	roCall := findToolByName(roProxied, DeferredToolCallName)

	if !rwSearch.(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("mcp_tool_search must be ReplaySafe")
	}
	if rwSearch.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("writable mcp_tool_search must NOT report IsReadOnly() == true (prevents FilterReadOnlyTools schema leak)")
	}
	if !roSearch.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("read-only mcp_tool_search must report IsReadOnly() == true")
	}
	if leaked := FilterReadOnlyTools(rwProxied); len(leaked) != 0 {
		t.Fatalf("FilterReadOnlyTools on writable proxy must drop both search and call tools, got %d", len(leaked))
	}
	if got := rwSearch.(versioned).DurableToolVersion(); !strings.HasPrefix(got, "1/mcp/tool_search/") || strings.HasPrefix(got, "1/mcp/tool_search/ro/") {
		t.Fatalf("writable mcp_tool_search DurableToolVersion = %q, want 1/mcp/tool_search/<digest>", got)
	}
	if got := roSearch.(versioned).DurableToolVersion(); !strings.HasPrefix(got, "1/mcp/tool_search/ro/") {
		t.Fatalf("read-only mcp_tool_search DurableToolVersion = %q, want 1/mcp/tool_search/ro/<digest>", got)
	}

	if rwCall.(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("writable mcp_tool_call must be ReplayUnsafe (ReplaySafe() == false)")
	}
	if roCall.(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("read-only mcp_tool_call must be ReplayUnsafe (ReplaySafe() == false)")
	}
	if got := rwCall.(versioned).DurableToolVersion(); !strings.HasPrefix(got, "1/mcp/tool_call/") || strings.HasPrefix(got, "1/mcp/tool_call/ro/") {
		t.Fatalf("writable mcp_tool_call DurableToolVersion = %q, want 1/mcp/tool_call/<digest>", got)
	}
	if got := roCall.(versioned).DurableToolVersion(); !strings.HasPrefix(got, "1/mcp/tool_call/ro/") {
		t.Fatalf("read-only mcp_tool_call DurableToolVersion = %q, want 1/mcp/tool_call/ro/<digest>", got)
	}

	// Contract drift: mutating one deferred tool's schema must change DurableToolVersion digest.
	mutated := make([]agent.Tool, len(tools))
	copy(mutated, tools)
	changed := newStubRemoteTool("srv", "t_00", "d", true)
	changed.schema = json.RawMessage(`{"type":"object","properties":{"v2":{"type":"string"}}}`)
	mutated[0] = changed
	mutCall := findToolByName(ApplyDeferredProxy(mutated, false, DeferredOptions{}), DeferredToolCallName)
	if mutCall.(versioned).DurableToolVersion() == rwCall.(versioned).DurableToolVersion() {
		t.Fatal("changing deferred tool schema must change DurableToolVersion digest")
	}
}

func TestDeferredCallRejectsAmbiguousCustomPrefixAndSearchByteCap(t *testing.T) {
	ctx := context.Background()

	// Custom prefix "x_" with remote "update" (full "x_update") and remote "x_update" (full "x_x_update").
	tA := &stubDeferredTool{
		server:      "custom",
		remote:      "update",
		fullName:    "x_update",
		description: "first update tool",
		schema:      json.RawMessage(`{"type":"object"}`),
		readOnly:    true,
		hasInfo:     true,
	}
	tB := &stubDeferredTool{
		server:      "custom",
		remote:      "x_update",
		fullName:    "x_x_update",
		description: "second update tool",
		schema:      json.RawMessage(`{"type":"object"}`),
		readOnly:    true,
		hasInfo:     true,
	}
	proxied := ApplyDeferredProxy([]agent.Tool{tA, tB}, false, DeferredOptions{MaxEagerTools: 1})
	callTool := findToolByName(proxied, DeferredToolCallName)
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"custom","tool":"x_update"}`), nil); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguity error for (server=custom, tool=x_update), got %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"tool":"x_update"}`), nil); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguity error for (tool=x_update), got %v", err)
	}
	// Unambiguous remote/full names still execute cleanly.
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"custom","tool":"update"}`), nil); err != nil {
		t.Fatalf("unambiguous remote name update failed: %v", err)
	}
	if _, err := callTool.Execute(ctx, json.RawMessage(`{"server":"custom","tool":"x_x_update"}`), nil); err != nil {
		t.Fatalf("unambiguous full name x_x_update failed: %v", err)
	}

	// Search byte cap: 10 tools with ~6KB schema each must truncate well before returning all 10 (~60KB > 32KB).
	bigPad := strings.Repeat("z", 6*1024)
	var bigTools []agent.Tool
	for i := range 10 {
		st := newStubRemoteTool("huge", fmt.Sprintf("op_%02d", i), "huge op", true)
		st.schema = json.RawMessage(fmt.Sprintf(`{"type":"object","description":%q}`, bigPad))
		bigTools = append(bigTools, st)
	}
	bigProxied := ApplyDeferredProxy(bigTools, false, DeferredOptions{})
	searchTool := findToolByName(bigProxied, DeferredToolSearchName)
	blocks, err := searchTool.Execute(ctx, json.RawMessage(`{"limit":10}`), nil)
	if err != nil {
		t.Fatalf("big search failed: %v", err)
	}
	var res deferredSearchResult
	if err := json.Unmarshal([]byte(blocks[0].Text), &res); err != nil {
		t.Fatalf("decode search result: %v", err)
	}
	if !res.Truncated || res.TotalMatches != 10 || res.Returned == 0 || res.Returned >= 10 {
		t.Fatalf("expected byte-capped truncation, got total=%d returned=%d truncated=%v", res.TotalMatches, res.Returned, res.Truncated)
	}
}

func TestFormatDeferredCatalogBlockDeterministicAndBareNamesOnly(t *testing.T) {
	if got := FormatDeferredCatalogBlock(nil); got != "" {
		t.Fatalf("expected empty block for nil tools, got %q", got)
	}

	t1 := newStubRemoteTool("zeta", "z_tool", "SECRET_DESCRIPTION_SHOULD_NOT_APPEAR", true)
	t1.schema = json.RawMessage(`{"type":"object","properties":{"secretSchemaField":{"type":"string"}}}`)
	t1b := newStubRemoteTool("zeta", "y_tool", "desc y", true)
	t2 := newStubRemoteTool("alpha", "b_tool", "desc b", true)
	t3 := newStubRemoteTool("alpha", "a_tool", "desc a", true)

	proxied := ApplyDeferredProxy([]agent.Tool{t1, t1b, t2, t3}, false, DeferredOptions{MaxEagerTools: 1})
	block := FormatDeferredCatalogBlock(proxied)
	want := "<deferred_mcp_tools>\n- alpha: a_tool, b_tool\n- zeta: y_tool, z_tool\n</deferred_mcp_tools>"
	if block != want {
		t.Fatalf("FormatDeferredCatalogBlock mismatch:\ngot:\n%s\nwant:\n%s", block, want)
	}
	if strings.Contains(block, "SECRET_DESCRIPTION") || strings.Contains(block, "secretSchemaField") {
		t.Fatalf("deferred catalog block leaked description or schema:\n%s", block)
	}
}

func TestDeferredSearchEnforcesSerializedBudgetForFirstHitAndEscaping(t *testing.T) {
	ctx := t.Context()

	t.Run("oversized_first_description_trimmed_within_32KiB", func(t *testing.T) {
		// Multi-byte UTF-8 description > 40 KiB, small schema.
		hugeDesc := strings.Repeat("说明", 10*1024) // 60 KiB UTF-8
		tl := newStubRemoteTool("huge", "desc_op", hugeDesc, true)
		proxied := ApplyDeferredProxy([]agent.Tool{tl}, false, DeferredOptions{MaxEagerSchemaBytes: 128})
		searchTool := findToolByName(proxied, DeferredToolSearchName)
		if searchTool == nil {
			t.Fatal("missing mcp_tool_search")
		}
		blocks, err := searchTool.Execute(ctx, json.RawMessage(`{"query":"desc_op"}`), nil)
		if err != nil {
			t.Fatalf("search failed: %v", err)
		}
		raw := blocks[0].Text
		if len(raw) > defaultDeferredSearchMaxBytes {
			t.Fatalf("serialized search response %d bytes exceeds 32 KiB cap (%d)", len(raw), defaultDeferredSearchMaxBytes)
		}
		var res deferredSearchResult
		if err := json.Unmarshal([]byte(raw), &res); err != nil {
			t.Fatalf("decode search result: %v", err)
		}
		if !res.Truncated || res.TotalMatches != 1 || res.Returned != 1 || len(res.Tools) != 1 {
			t.Fatalf("unexpected truncated result: %+v", res)
		}
		hit := res.Tools[0]
		if hit.SchemaOmitted || len(hit.InputSchema) == 0 {
			t.Fatalf("expected small inputSchema to remain intact, got omitted=%v schema=%s", hit.SchemaOmitted, hit.InputSchema)
		}
		if !utf8.ValidString(hit.Description) || !strings.HasSuffix(hit.Description, "...") {
			t.Fatalf("expected valid UTF-8 truncated description ending with ..., got len=%d", len(hit.Description))
		}
		if hit.Note == "" {
			t.Fatal("expected explicit truncation note on oversized hit")
		}
	})

	t.Run("oversized_first_schema_omitted_and_marked", func(t *testing.T) {
		tl := newStubRemoteTool("huge", "schema_op", "short description", true)
		tl.schema = json.RawMessage(fmt.Sprintf(`{"type":"object","description":%q}`, strings.Repeat("x", 48*1024)))
		proxied := ApplyDeferredProxy([]agent.Tool{tl}, false, DeferredOptions{MaxEagerSchemaBytes: 128})
		searchTool := findToolByName(proxied, DeferredToolSearchName)
		blocks, err := searchTool.Execute(ctx, json.RawMessage(`{"query":"schema_op"}`), nil)
		if err != nil {
			t.Fatalf("search failed: %v", err)
		}
		raw := blocks[0].Text
		if len(raw) > defaultDeferredSearchMaxBytes {
			t.Fatalf("serialized search response %d bytes exceeds 32 KiB cap (%d)", len(raw), defaultDeferredSearchMaxBytes)
		}
		var res deferredSearchResult
		if err := json.Unmarshal([]byte(raw), &res); err != nil {
			t.Fatalf("decode search result: %v", err)
		}
		if !res.Truncated || res.TotalMatches != 1 || res.Returned != 1 || len(res.Tools) != 1 {
			t.Fatalf("unexpected result: %+v", res)
		}
		hit := res.Tools[0]
		if !hit.SchemaOmitted || len(hit.InputSchema) != 0 {
			t.Fatalf("expected oversized inputSchema omitted and flagged, got omitted=%v schemaLen=%d", hit.SchemaOmitted, len(hit.InputSchema))
		}
		if hit.Note == "" || hit.Description != "short description" {
			t.Fatalf("expected explicit note and preserved short description, got %+v", hit)
		}
	})

	t.Run("json_escaping_expansion_respects_serialized_budget", func(t *testing.T) {
		// Raw length is ~8 KiB (< 32 KiB), but '<' escapes to "\u003c" (6x = ~48 KiB > 32 KiB)!
		escapedDesc := strings.Repeat("<", 8*1024)
		tl := newStubRemoteTool("escape", "html_op", escapedDesc, true)
		proxied := ApplyDeferredProxy([]agent.Tool{tl}, false, DeferredOptions{MaxEagerSchemaBytes: 128})
		searchTool := findToolByName(proxied, DeferredToolSearchName)
		blocks, err := searchTool.Execute(ctx, json.RawMessage(`{"query":"html_op"}`), nil)
		if err != nil {
			t.Fatalf("search failed: %v", err)
		}
		raw := blocks[0].Text
		if len(raw) > defaultDeferredSearchMaxBytes {
			t.Fatalf("JSON-escaped response %d bytes exceeds 32 KiB cap (%d)", len(raw), defaultDeferredSearchMaxBytes)
		}
		var res deferredSearchResult
		if err := json.Unmarshal([]byte(raw), &res); err != nil {
			t.Fatalf("decode search result: %v", err)
		}
		if !res.Truncated || res.Returned != 1 {
			t.Fatalf("expected truncated=true returned=1 for escaping-expanded hit, got %+v", res)
		}
	})
}
