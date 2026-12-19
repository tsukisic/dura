package provider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
)

func TestStreamPropagatesIdentityAndDelegatedToken(t *testing.T) {
	var gotHeaders http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()

	client, err := New(Config{
		API:     OpenAIChatCompletions,
		BaseURL: server.URL,
		APIKey:  "static-master-key",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := agent.WithIdentity(context.Background(), agent.RequestIdentity{
		TraceID:       "tr-123",
		AgentID:       "worker-a",
		ParentAgentID: "root",
		ToolCallID:    "tc-9",
	})
	ctx = agent.WithCredentialFunc(ctx, func(_ context.Context, req agent.CredentialRequest) (string, error) {
		if req.Identity.TraceID != "tr-123" || !strings.HasPrefix(req.TargetURL, server.URL) {
			return "", fmt.Errorf("unexpected credential request: %+v", req)
		}
		return "delegated-eddsa-token", nil
	})

	reply, err := client.Stream(ctx, agent.Request{
		Model:    "gpt-test",
		Messages: []agent.Message{{Role: "user", Content: []agent.Block{{Type: "text", Text: "hi"}}}},
	}, func(agent.Block) error { return nil })
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if len(reply.Content) == 0 || reply.Content[0].Text != "ok" {
		t.Fatalf("unexpected reply: %+v", reply)
	}
	if got := gotHeaders.Get("Authorization"); got != "Bearer delegated-eddsa-token" {
		t.Fatalf("Authorization = %q", got)
	}
	if gotHeaders.Get("X-Trace-Id") != "tr-123" || gotHeaders.Get("X-Agent-Id") != "worker-a" ||
		gotHeaders.Get("X-Parent-Agent-Id") != "root" || gotHeaders.Get("X-Tool-Call-Id") != "tc-9" {
		t.Fatalf("unexpected correlation headers: %+v", gotHeaders)
	}
}

func TestStreamDelegatedTokenFailureNeverFallsBackAndRedactsEcho(t *testing.T) {
	called := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprintf(w, `{"error":{"message":"bad token %s"}}`, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	}))
	defer server.Close()

	client, err := New(Config{
		API:     OpenAIChatCompletions,
		BaseURL: server.URL,
		APIKey:  "static-master-key",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Expired/failed delegated token must fail closed without touching server.
	failCtx := agent.WithCredentialFunc(context.Background(), func(context.Context, agent.CredentialRequest) (string, error) {
		return "", errors.New("token expired")
	})
	_, err = client.Stream(failCtx, agent.Request{Model: "gpt-test"}, nil)
	if err == nil || !strings.Contains(err.Error(), "token expired") {
		t.Fatalf("expected credential error, got %v", err)
	}
	if called {
		t.Fatal("server should not be called when delegated credential fails")
	}

	// Echoed dynamic token in upstream error body must be redacted.
	secretToken := "dyn-secret-xyz-987" //gitleaks:allow
	echoCtx := agent.WithCredentialFunc(context.Background(), func(context.Context, agent.CredentialRequest) (string, error) {
		return secretToken, nil
	})
	_, err = client.Stream(echoCtx, agent.Request{Model: "gpt-test"}, nil)
	if err == nil {
		t.Fatal("expected HTTP 401 error")
	}
	if strings.Contains(err.Error(), secretToken) {
		t.Fatalf("dynamic token leaked in error: %v", err)
	}
	if !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("expected redacted marker, got: %v", err)
	}
}

func TestStreamRejectsRedirectsAndRouteVersionIgnoresToken(t *testing.T) {
	redirectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.invalid/steal", http.StatusFound)
	}))
	defer redirectServer.Close()

	client, err := New(Config{
		API:     OpenAIChatCompletions,
		BaseURL: redirectServer.URL,
		APIKey:  "secret-key",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Stream(context.Background(), agent.Request{Model: "gpt-test"}, nil)
	if err == nil || !strings.Contains(err.Error(), "redirects are disabled") {
		t.Fatalf("expected redirect error, got %v", err)
	}

	reg, err := LoadRegistry()
	if err != nil {
		t.Fatalf("LoadRegistry: %v", err)
	}
	v1 := reg.ModelRouteVersion("openai/gpt-5.4")
	m, err := reg.Resolve("openai/gpt-5.4")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := reg.OverrideModel(m, "", "rotated-key-2", false); err != nil {
		t.Fatalf("OverrideModel: %v", err)
	}
	v2 := reg.ModelRouteVersion("openai/gpt-5.4")
	if v1 == "" || v1 != v2 {
		t.Fatalf("ModelRouteVersion changed across key rotation: %q vs %q", v1, v2)
	}
}
