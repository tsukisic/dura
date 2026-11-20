package extensions_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
)

func requestControlHost(t *testing.T) (*extensions.Host, string) {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is required for the extension subprocess")
	}
	log := filepath.Join(t.TempDir(), "calls.jsonl")
	t.Setenv("GOPI_REQUEST_CONTROL_LOG", log)
	return openRequestControlHost(t), log
}

func openRequestControlHost(t *testing.T) *extensions.Host {
	t.Helper()
	path, err := filepath.Abs("testdata/request-control.mjs")
	if err != nil {
		t.Fatal(err)
	}
	host, err := extensions.Open(t.Context(), t.TempDir(), []string{path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close() })
	return host
}

func requestControlConfig(t *testing.T, host *extensions.Host, api provider.API, url string) session.Config {
	t.Helper()
	models := filepath.Join(t.TempDir(), "models.json")
	data := fmt.Sprintf(`{"providers":{"fixture":{"api":%q,"baseUrl":%q,"apiKey":"fixture-key","models":[{"id":"default"},{"id":"selected","aliases":["selected-alias"],"thinkingLevels":["off","high"]}]}}}`, api, url+"/v1")
	if err := os.WriteFile(models, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	registry, err := provider.LoadRegistry(models)
	if err != nil {
		t.Fatal(err)
	}
	hooks := host.Hooks()
	tools, err := hooks.WrapTools(host.Tools())
	if err != nil {
		t.Fatal(err)
	}
	return session.Config{
		Model: "fixture/default", System: "default system", Tools: tools,
		Provider: hooks.WrapProvider(registry), Controls: session.NewControls(false),
	}
}

func TestProcessRequestControlHTTP(t *testing.T) {
	tests := []struct {
		api                  provider.API
		path, thinking, done string
	}{
		{provider.OpenAIResponses, "/v1/responses", `"reasoning":{"effort":"high"`,
			`{"type":"response.completed","response":{"status":"completed"}}`},
		{provider.OpenAIChatCompletions, "/v1/chat/completions", `"reasoning_effort":"high"`,
			`{"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]}`},
		{provider.AnthropicMessages, "/v1/messages", `"output_config":{"effort":"high"}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}` + "\n\ndata: " + `{"type":"message_stop"}`},
	}
	for _, test := range tests {
		t.Run(string(test.api), func(t *testing.T) {
			host, log := requestControlHost(t)
			captured := make(chan string, 4)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != test.path {
					t.Errorf("endpoint = %s, want %s", r.URL.Path, test.path)
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				captured <- string(body)
				writeSSE(w, test.done)
			}))
			defer srv.Close()
			s, err := session.New(requestControlConfig(t, host, test.api, srv.URL))
			if err != nil {
				t.Fatal(err)
			}
			for _, prompt := range []string{"unknown model", "unsupported thinking", "unknown tool"} {
				if err := s.Prompt(t.Context(), prompt); err == nil {
					t.Fatalf("invalid selection accepted for %q", prompt)
				}
			}
			if len(captured) != 0 || len(s.Messages()) != 0 {
				t.Fatal("invalid selection reached history or HTTP")
			}
			var bodies []string
			for _, prompt := range []string{"selected request", "empty tools", "defaults"} {
				if err := s.Prompt(t.Context(), prompt); err != nil {
					t.Fatal(err)
				}
				bodies = append(bodies, <-captured)
			}
			requireBody(t, bodies[0], `"model":"selected"`, test.thinking, `"temperature":0.25`, "turn system / logical", `"name":"allowed"`)
			if strings.Contains(bodies[0], `"name":"hidden"`) || strings.Contains(bodies[1], `"tools"`) {
				t.Fatalf("unexpected tool declaration: %v", bodies[:2])
			}
			requireBody(t, bodies[2], `"model":"default"`, "default system / logical", `"name":"hidden"`)
			if s.Model() != "fixture/default" {
				t.Fatalf("session model changed to %q", s.Model())
			}
			raw, err := os.ReadFile(log)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "fixture-key") {
				t.Fatal("extension saw the route credential")
			}
		})
	}
}

func writeSSE(w http.ResponseWriter, data string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: %s\n\n", data)
}

func requireBody(t *testing.T, body string, fragments ...string) {
	t.Helper()
	for _, fragment := range fragments {
		if !strings.Contains(body, fragment) {
			t.Errorf("body missing %q: %s", fragment, body)
		}
	}
}

func TestProcessRequestControlDurableReopen(t *testing.T) {
	host, log := requestControlHost(t)
	captured := make(chan string, 4)
	var calls atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		captured <- string(body)
		switch calls.Add(1) {
		case 1, 3:
			<-r.Context().Done()
		case 2:
			writeSSE(w, `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"kept","function":{"name":"allowed","arguments":"{\"value\":\"original\"}"}},{"index":1,"id":"hidden","function":{"name":"hidden","arguments":"{}"}},{"index":2,"id":"denied","function":{"name":"allowed","arguments":"{\"value\":\"deny\"}"}}]},"finish_reason":"tool_calls"}]}`)
		default:
			writeSSE(w, `{"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]}`)
		}
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "conversation.sqlite")
	open := func(host *extensions.Host) *durablesession.Session {
		cfg := requestControlConfig(t, host, provider.OpenAIChatCompletions, srv.URL)
		s, err := durablesession.Open(ctx, path, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	interrupt := func(s *durablesession.Session, run func(context.Context) error, beforeCancel func()) {
		t.Helper()
		runCtx, stop := context.WithCancel(ctx)
		defer stop()
		finished := make(chan error, 1)
		go func() { finished <- run(runCtx) }()
		beforeCancel()
		stop()
		if err := <-finished; !errors.Is(err, context.Canceled) || !s.HasPending() {
			t.Fatalf("interrupted request err=%v pending=%t", err, s.HasPending())
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	readBody := func() string {
		t.Helper()
		select {
		case body := <-captured:
			return body
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return ""
		}
	}

	s := open(host)
	var first, next string
	interrupt(s, func(ctx context.Context) error { return s.Prompt(ctx, "selected request") }, func() { first = readBody() })
	_ = host.Close()

	host = openRequestControlHost(t)
	s = open(host)
	interrupt(s, s.Resume, func() {
		replayed := readBody()
		if replayed != first {
			t.Fatalf("checkpointed request changed on reopen:\n%s\n%s", first, replayed)
		}
		requireBody(t, replayed, `"model":"selected"`, `"reasoning_effort":"high"`, `"name":"allowed"`)
		next = readBody()
		requireBody(t, next, `"model":"default"`, "original rewritten settled", "was not declared for this request", "denied by fixture")
	})
	_ = host.Close()

	s = open(openRequestControlHost(t))
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if body := readBody(); body != next {
		t.Fatalf("receipt context changed on reopen:\n%s\n%s", next, body)
	}
	messages := s.Messages()
	if len(messages) != 6 || string(messages[1].Content[0].Arguments) != `{"value":"original"}` ||
		messages[2].IsError || !messages[3].IsError || !messages[4].IsError {
		t.Fatalf("unexpected committed messages: %+v", messages)
	}
	logged, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(logged), `"method":"hook/before_agent_start"`) != 1 ||
		strings.Count(string(logged), `"method":"hook/tool_call"`) != 2 ||
		strings.Count(string(logged), `"method":"tool/call"`) != 1 {
		t.Fatalf("reopen repeated a hook or executor: %s", logged)
	}
	// Also check the executor's wire parameters directly.
	var executed struct {
		Params struct{ Arguments map[string]string }
	}
	for _, line := range strings.Split(string(logged), "\n") {
		if strings.Contains(line, `"method":"tool/call"`) {
			if err := json.Unmarshal([]byte(line), &executed); err != nil {
				t.Fatal(err)
			}
		}
	}
	if executed.Params.Arguments["value"] != "original rewritten" {
		t.Fatalf("executor arguments = %v", executed.Params.Arguments)
	}
}
