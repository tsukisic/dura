package durablesession_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
)

func startLargeDeferredMockMCPServer(t *testing.T, toolCount int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			tools := make([]mcpclient.ToolDefinition, 0, toolCount)
			for i := 1; i <= toolCount; i++ {
				tools = append(tools, mcpclient.ToolDefinition{
					Name:        fmt.Sprintf("op_%02d", i),
					Description: fmt.Sprintf("Deferred remote operation %02d", i),
					InputSchema: json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
					Annotations: &mcpclient.ToolAnnotations{ReadOnlyHint: i <= 2},
				})
			}
			body, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result":  map[string]any{"tools": tools},
			})
			_, _ = w.Write(body)
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			body, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"content": []map[string]string{{
						"type": "text",
						"text": fmt.Sprintf("executed:%s:%s", p.Name, string(p.Arguments)),
					}},
				},
			})
			_, _ = w.Write(body)
		}
	}))
}

func TestDeferredMCPProxyHookBoundaryAndFingerprints(t *testing.T) {
	ctx := context.Background()
	srv := startLargeDeferredMockMCPServer(t, 10)
	defer srv.Close()

	client, err := mcpclient.New(mcpclient.Config{
		ServerName:      "mega",
		Endpoint:        srv.URL,
		Trusted:         true,
		ContractVersion: "v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(ctx)
	if err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	rawTools, err := client.Tools(ctx)
	if err != nil || len(rawTools) != 10 {
		t.Fatalf("client.Tools: len=%d err=%v", len(rawTools), err)
	}

	rwProxy := mcpclient.ApplyDeferredProxy(rawTools, false, mcpclient.DeferredOptions{})
	roProxy := mcpclient.ApplyDeferredProxy(rawTools, true, mcpclient.DeferredOptions{})

	// Verify ReplayPolicy & distinct durable fingerprints between ro and rw mcp_tool_call.
	fingerprint := func(tl agent.Tool) ([sha256.Size]byte, durable.ReplayPolicy, string) {
		pol := durable.ReplayUnsafe
		if rs, ok := tl.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
			pol = durable.ReplaySafe
		}
		ver := tl.(durablesession.ToolVersion).DurableToolVersion()
		b, err := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Replay  durable.ReplayPolicy
		}{tl.Spec(), fmt.Sprintf("%T", tl), ver, pol})
		if err != nil {
			t.Fatal(err)
		}
		return sha256.Sum256(b), pol, ver
	}

	_, searchPol, searchVer := fingerprint(rwProxy[0])
	if searchPol != durable.ReplaySafe || !strings.HasPrefix(searchVer, "1/mcp/tool_search/") || strings.HasPrefix(searchVer, "1/mcp/tool_search/ro/") {
		t.Fatalf("mcp_tool_search binding mismatch: pol=%s ver=%q", searchPol, searchVer)
	}
	rwFP, rwPol, rwVer := fingerprint(rwProxy[1])
	roFP, roPol, roVer := fingerprint(roProxy[1])
	if rwPol != durable.ReplayUnsafe || roPol != durable.ReplayUnsafe {
		t.Fatalf("mcp_tool_call must be ReplayUnsafe: rw=%s ro=%s", rwPol, roPol)
	}
	if !strings.HasPrefix(rwVer, "1/mcp/tool_call/") || strings.HasPrefix(rwVer, "1/mcp/tool_call/ro/") || !strings.HasPrefix(roVer, "1/mcp/tool_call/ro/") {
		t.Fatalf("mcp_tool_call versions mismatch: rw=%q ro=%q", rwVer, roVer)
	}
	if rwFP == roFP {
		t.Fatal("read-only and writable mcp_tool_call must produce distinct durable fingerprints")
	}

	// End-to-end durablesession run verifying explicit Hook boundary:
	// PreToolUse / PostToolUse fire on outer mcp_tool_search and mcp_tool_call, NEVER on inner mega__op_05.
	var (
		mu          sync.Mutex
		preNames    []string
		preCallArgs string
		postNames   []string
	)
	hooks := durablesession.HookFuncs{
		OnPreToolUse: func(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
			mu.Lock()
			preNames = append(preNames, ev.ToolName)
			if ev.ToolName == mcpclient.DeferredToolCallName {
				preCallArgs = string(ev.Arguments)
			}
			mu.Unlock()
			return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
		},
		OnPostToolUse: func(_ context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
			mu.Lock()
			postNames = append(postNames, ev.ToolName)
			mu.Unlock()
			return durablesession.PostToolUseResult{}, nil
		},
	}

	turn := 0
	var callResultText string
	prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		turn++
		switch turn {
		case 1:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "c-search",
					Name:      mcpclient.DeferredToolSearchName,
					Arguments: json.RawMessage(`{"server":"mega","query":"op_05"}`),
				}},
			}, nil
		case 2:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "c-call",
					Name:      mcpclient.DeferredToolCallName,
					Arguments: json.RawMessage(`{"server":"mega","tool":"op_05","arguments":{"q":"hi"}}`),
				}},
			}, nil
		default:
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "c-call" && len(m.Content) > 0 {
					callResultText = m.Content[0].Text
				}
			}
			return agent.Reply{
				StopReason: "stop",
				Content:    []agent.Block{{Type: "text", Text: "all done"}},
			}, nil
		}
	}}

	dbPath := filepath.Join(t.TempDir(), "deferred-hooks.sqlite")
	sess, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Model:    "fixture",
		Provider: prov,
		Tools:    rwProxy,
	}, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	if err := sess.Prompt(ctx, "search and invoke deferred tool"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if callResultText != `executed:op_05:{"q":"hi"}` {
		t.Fatalf("unexpected delegated call result: %q", callResultText)
	}

	mu.Lock()
	defer mu.Unlock()
	wantHooks := []string{mcpclient.DeferredToolSearchName, mcpclient.DeferredToolCallName}
	if !slices.Equal(preNames, wantHooks) {
		t.Fatalf("PreToolUse hook boundary mismatch: got %v, want %v", preNames, wantHooks)
	}
	if !slices.Equal(postNames, wantHooks) {
		t.Fatalf("PostToolUse hook boundary mismatch: got %v, want %v", postNames, wantHooks)
	}
	if !strings.Contains(preCallArgs, `"server":"mega"`) || !strings.Contains(preCallArgs, `"tool":"op_05"`) {
		t.Fatalf("PreToolUse on mcp_tool_call missing outer server/tool arguments: %s", preCallArgs)
	}
}
