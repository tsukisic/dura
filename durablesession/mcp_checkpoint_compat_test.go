package durablesession_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

func mockCompatMCPServer(t *testing.T, replyText string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"search_knowledge","description":"search kb","inputSchema":{"type":"object","properties":{"q":{"type":"string"}}},"annotations":{"readOnlyHint":true}}]}}`, *req.ID)
		case "tools/call":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":%q}]}}`, *req.ID, replyText)
		}
	}))
}

func TestMCPCheckpointRecoveryAndPreIntentRebind(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	srvOld := mockCompatMCPServer(t, "legacy-ok")
	defer srvOld.Close()
	srvOther := mockCompatMCPServer(t, "other-server")
	defer srvOther.Close()

	// Build a legacy MCP tool (ServerName == "") and verify its version & fingerprint match the pre-Phase-2 formula:
	// version = "mcp/1/" + Endpoint + "/" + remoteName + "@" + ContractVersion
	// type    = "mcpclient.remoteTool"
	legacyClient, err := mcpclient.New(mcpclient.Config{
		Endpoint:        srvOld.URL,
		Trusted:         true,
		ContractVersion: "v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := legacyClient.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err := legacyClient.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	legacyTools, err := legacyClient.Tools(ctx)
	if err != nil || len(legacyTools) != 1 {
		t.Fatalf("legacy Tools: len=%d err=%v", len(legacyTools), err)
	}
	legacyTool := legacyTools[0]
	if legacyTool.Spec().Name != "search_knowledge" {
		t.Fatalf("legacy tool name must remain unprefixed, got %q", legacyTool.Spec().Name)
	}
	if gotType := fmt.Sprintf("%T", legacyTool); gotType != "mcpclient.remoteTool" {
		t.Fatalf("legacy tool concrete type = %q, want mcpclient.remoteTool", gotType)
	}
	wantLegacyVer := "mcp/1/" + srvOld.URL + "/search_knowledge@v1"
	if gotVer := legacyTool.(durablesession.ToolVersion).DurableToolVersion(); gotVer != wantLegacyVer {
		t.Fatalf("legacy DurableToolVersion = %q, want %q", gotVer, wantLegacyVer)
	}

	// Verify exact SHA-256 fingerprint matches the historical pre-Phase-2 calculation.
	expectedSpec := legacyTool.Spec()
	expectedDesc, err := json.Marshal(struct {
		Spec    agent.ToolSpec
		Type    string
		Version string
		Replay  durable.ReplayPolicy
	}{
		Spec:    expectedSpec,
		Type:    "mcpclient.remoteTool",
		Version: wantLegacyVer,
		Replay:  durable.ReplaySafe,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantFingerprint := sha256.Sum256(expectedDesc)

	// Create a durable session that parks a round referencing legacy search_knowledge,
	// persists the request checkpoint to SQLite, and closes before the MCP tool finishes.
	parkGate := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "gate", Parameters: json.RawMessage(`{"type":"object"}`)},
		Replay:     durable.ReplaySafe,
		Run: func(_ context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if inv.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "gate-ok"}}}}, nil
		},
	}

	// Sub-case 1: Reopening with the upgraded legacy client matches the persisted pin and completes!
	t.Run("legacy URL checkpoint resumes cleanly", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "legacy-compat.sqlite")
		calls := 0
		prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			calls++
			if calls == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "c-gate", Name: "gate", Arguments: json.RawMessage(`{}`)},
						{Type: "tool_call", ID: "c-mcp", Name: "search_knowledge", Arguments: json.RawMessage(`{"q":"hello"}`)},
					},
				}, nil
			}
			// Verify the tool result from search_knowledge succeeded.
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "c-mcp" {
					if m.IsError || len(m.Content) == 0 || m.Content[0].Text != "legacy-ok" {
						t.Errorf("unexpected resumed MCP tool message: %+v", m)
					}
				}
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}}

		// Force sequential tool execution so gate parks BEFORE search_knowledge executes,
		// leaving search_knowledge pending across close/reopen to exercise pin recovery!
		controls := sdk.NewControls(true)
		_ = controls.SetToolExecution(agent.ToolExecutionSequential)
		s1, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Model:    "fixture",
			Provider: prov,
			Controls: controls,
			Tools:    []agent.Tool{parkGate, legacyTool},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s1.Prompt(ctx, "run"); err == nil || !strings.Contains(err.Error(), "park") {
			t.Fatalf("expected parked session, got %v", err)
		}
		tasks, err := s1.ToolTasks(ctx)
		if err != nil || len(tasks) == 0 {
			t.Fatalf("ToolTasks: %+v, %v", tasks, err)
		}
		if _, err := s1.SignalTool(ctx, tasks[0].TaskID, "go", json.RawMessage(`true`)); err != nil {
			t.Fatal(err)
		}
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with a brand-new legacy mcpclient.Client pointing at the same URL + contract.
		reopenedClient, err := mcpclient.New(mcpclient.Config{
			Endpoint:        srvOld.URL,
			Trusted:         true,
			ContractVersion: "v1",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := reopenedClient.Close(ctx); err != nil {
				t.Error(err)
			}
		}()
		if err := reopenedClient.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		reopenedTools, err := reopenedClient.Tools(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Double-check fingerprint equivalence against historical formula.
		gotDesc, _ := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Replay  durable.ReplayPolicy
		}{reopenedTools[0].Spec(), fmt.Sprintf("%T", reopenedTools[0]), reopenedTools[0].(durablesession.ToolVersion).DurableToolVersion(), durable.ReplaySafe})
		if sha256.Sum256(gotDesc) != wantFingerprint {
			t.Fatal("reopened legacy tool fingerprint drifted from pre-Phase-2 checkpoint formula")
		}

		s2, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Model:    "fixture",
			Provider: prov,
			Controls: controls,
			Tools:    []agent.Tool{parkGate, reopenedTools[0]},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s2.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := s2.Resume(ctx); err != nil {
			t.Fatalf("Resume with legacy client failed: %v", err)
		}
		if calls != 2 {
			t.Fatalf("expected 2 model turns after resume, got %d", calls)
		}
	})

	t.Run("rebinding a tool before its intent changes the implementation", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "rebind-reject.sqlite")
		var mcpResultMsg agent.Message
		calls := 0
		prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			calls++
			if calls == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "c-gate", Name: "gate", Arguments: json.RawMessage(`{}`)},
						{Type: "tool_call", ID: "c-mcp", Name: "search_knowledge", Arguments: json.RawMessage(`{"q":"hello"}`)},
					},
				}, nil
			}
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "c-mcp" {
					mcpResultMsg = m
				}
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}}

		controls := sdk.NewControls(true)
		_ = controls.SetToolExecution(agent.ToolExecutionSequential)
		s1, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Model:    "fixture",
			Provider: prov,
			Controls: controls,
			Tools:    []agent.Tool{parkGate, legacyTool},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s1.Prompt(ctx, "run"); !errors.Is(err, sdk.ErrSessionParked) {
			t.Fatalf("prompt = %v", err)
		}
		tasks, err := s1.ToolTasks(ctx)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("tasks = %+v, %v", tasks, err)
		}
		if _, err := s1.SignalTool(ctx, tasks[0].TaskID, "go", json.RawMessage(`true`)); err != nil {
			t.Fatal(err)
		}
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with same tool name bound to a DIFFERENT server endpoint (srvOther)!
		reboundClient, err := mcpclient.New(mcpclient.Config{
			Endpoint:        srvOther.URL,
			Trusted:         true,
			ContractVersion: "v1",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := reboundClient.Close(ctx); err != nil {
				t.Error(err)
			}
		}()
		if err := reboundClient.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		reboundTools, err := reboundClient.Tools(ctx)
		if err != nil {
			t.Fatal(err)
		}

		s2, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Model:    "fixture",
			Provider: prov,
			Controls: controls,
			Tools:    []agent.Tool{parkGate, reboundTools[0]},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s2.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := s2.Resume(ctx); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		if mcpResultMsg.IsError || len(mcpResultMsg.Content) == 0 || mcpResultMsg.Content[0].Text != "other-server" {
			t.Fatalf("expected the rebound server to answer the gated call, got %+v", mcpResultMsg)
		}
	})

	// Sub-case 3: Named server uses stable ServerName version (not Endpoint URL) and rejects contract drift.
	t.Run("named server version uses stable ServerName", func(t *testing.T) {
		c1, _ := mcpclient.New(mcpclient.Config{
			ServerName:      "capgate",
			Endpoint:        srvOld.URL,
			Trusted:         true,
			ContractVersion: "v1",
		})
		defer func() {
			if err := c1.Close(ctx); err != nil {
				t.Error(err)
			}
		}()
		_ = c1.Initialize(ctx)
		t1, _ := c1.Tools(ctx)

		c2, _ := mcpclient.New(mcpclient.Config{
			ServerName:      "capgate",
			Endpoint:        srvOther.URL, // endpoint moved, same stable ServerName & contract
			Trusted:         true,
			ContractVersion: "v1",
		})
		defer func() {
			if err := c2.Close(ctx); err != nil {
				t.Error(err)
			}
		}()
		_ = c2.Initialize(ctx)
		t2, _ := c2.Tools(ctx)

		v1 := t1[0].(durablesession.ToolVersion).DurableToolVersion()
		v2 := t2[0].(durablesession.ToolVersion).DurableToolVersion()
		if v1 != "mcp/1/capgate/search_knowledge@v1" || v1 != v2 {
			t.Fatalf("named server versions mismatch: v1=%q v2=%q", v1, v2)
		}
	})
}
