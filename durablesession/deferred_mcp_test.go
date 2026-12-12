package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
)

func startLargeDeferredMockMCPServer(t *testing.T, toolCount int, changeSchema *atomic.Bool) *httptest.Server {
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
				schema := json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`)
				if i == 1 && changeSchema.Load() {
					schema = json.RawMessage(`{"type":"object","properties":{"q":{"type":"integer"}}}`)
				}
				tools = append(tools, mcpclient.ToolDefinition{
					Name:        fmt.Sprintf("op_%02d", i),
					Description: fmt.Sprintf("Deferred remote operation %02d", i),
					InputSchema: schema,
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
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	var changeSchema atomic.Bool
	srv := startLargeDeferredMockMCPServer(t, 10, &changeSchema)
	t.Cleanup(srv.Close)
	rawCatalog := func(t *testing.T, trusted bool, version string) []agent.Tool {
		t.Helper()
		client, err := mcpclient.New(mcpclient.Config{
			ServerName: "mega", Endpoint: srv.URL, Trusted: trusted, ContractVersion: version,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := client.Close(context.WithoutCancel(ctx)); err != nil {
				t.Errorf("close MCP client: %v", err)
			}
		})
		if err := client.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		tools, err := client.Tools(ctx)
		if err != nil || len(tools) != 10 {
			t.Fatalf("client.Tools: len=%d err=%v", len(tools), err)
		}
		return tools
	}
	rawTools := rawCatalog(t, true, "v1")
	rwProxy := mcpclient.ApplyDeferredProxy(rawTools, false, mcpclient.DeferredOptions{})
	roProxy := mcpclient.ApplyDeferredProxy(rawTools, true, mcpclient.DeferredOptions{})
	for i, name := range mcpclient.DeferredToolNames() {
		for _, tl := range []agent.Tool{rwProxy[i], roProxy[i]} {
			if tl.Spec().Name != name || tl.(agent.ReplaySafeTool).ReplaySafe() != (name == mcpclient.DeferredToolSearchName) {
				t.Fatalf("unexpected proxy name or replay policy: %q", tl.Spec().Name)
			}
		}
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

	var pinned durable.Task
	if err := sess.Transaction(ctx, func(tx *durable.Tx) error {
		sub, err := tx.LatestSubmission(durable.RootConversationID)
		if err != nil {
			return err
		}
		pinned, err = tx.GetTask(sub.GenerationID)
		return err
	}); err != nil {
		t.Fatalf("load persisted tool pin: %v", err)
	}
	slices.Reverse(rawTools)
	for _, tc := range []struct {
		name                             string
		readOnly, trusted, schemaChanged bool
		version                          string
		wantErr                          error
	}{
		{name: "reverse registration", trusted: true, version: "v1"},
		{name: "read-only proxy", readOnly: true, trusted: true, version: "v1", wantErr: durablesession.ErrToolFingerprintMismatch},
		{name: "inner permission change", version: "v1", wantErr: durablesession.ErrToolFingerprintMismatch},
		{name: "inner version change", trusted: true, version: "v2", wantErr: durablesession.ErrToolFingerprintMismatch},
		{name: "inner schema change", trusted: true, version: "v1", schemaChanged: true, wantErr: durablesession.ErrToolFingerprintMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changeSchema.Store(tc.schemaChanged)
			tools := rawTools
			if !tc.trusted || tc.version != "v1" || tc.schemaChanged {
				tools = rawCatalog(t, tc.trusted, tc.version)
			}
			proxy := mcpclient.ApplyDeferredProxy(tools, tc.readOnly, mcpclient.DeferredOptions{})
			if err := durablesession.VerifyTaskToolFingerprints(pinned, proxy); !errors.Is(err, tc.wantErr) {
				t.Fatalf("verify persisted pin: %v, want %v", err, tc.wantErr)
			}
		})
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
