package memory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const modelReplyFixture = `{"id":"completion","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"你好"}}]}`

func TestChatClientCompletesAndStreamsToolCallFragments(t *testing.T) {
	var paths []string
	var auth []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		auth = append(auth, r.Header.Get("Authorization"))
		var req struct {
			Model    string
			Stream   bool
			Messages []ChatMessage
			Tools    []struct {
				Function struct{ Name string }
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		if req.Model != "test/chat" {
			t.Errorf("model: %+v", req)
		}
		if !req.Stream {
			// The whole-conversation call carries no tool list.
			if len(req.Tools) != 0 {
				t.Errorf("tools sent without streaming: %+v", req.Tools)
			}
			_, _ = w.Write([]byte(modelReplyFixture))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if last := req.Messages[len(req.Messages)-1]; last.Role == "tool" {
			// The second turn answers the tool, as a model does.
			if last.ToolCallID != "call_1" || last.Content != `{"echoed":"甲"}` {
				t.Errorf("tool answer: %+v", last)
			}
			fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"完成"}}]}`)
			fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
			return
		}
		if len(req.Tools) != 1 || req.Tools[0].Function.Name != "echo" {
			t.Errorf("unexpected tools: %+v", req.Tools)
		}
		// The tool call arrives in fragments, as OpenAI-compatible servers send it.
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"查"}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"一下"}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"ec","arguments":"{\"text\":"}}]}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"ho","arguments":"\"甲\"}"}}]}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"tool_calls"}]}`)
	}))
	defer server.Close()

	client := newChatClient(server.URL+"/v1", "fixture-key", "test/chat")
	reply, err := client.Complete(context.Background(), []ChatMessage{{Role: "user", Content: "hi"}})
	if err != nil || reply.Content != "你好" {
		t.Fatalf("complete: %+v %v", reply, err)
	}
	if paths[0] != "/v1/chat/completions" || auth[0] != "Bearer fixture-key" {
		t.Fatalf("path or key: %q %q", paths, auth)
	}

	var streamed []string
	var calls []ToolCall
	tools := []Tool{{Name: "echo", Run: func(_ context.Context, arguments string) (string, error) {
		if arguments != `{"text":"甲"}` {
			t.Errorf("tool arguments: %q", arguments)
		}
		return `{"echoed":"甲"}`, nil
	}}}
	result, err := client.RunToolLoop(context.Background(), []ChatMessage{{Role: "user", Content: "hi"}}, tools, toolLoopOptions{
		MaxStep: 5,
		OnText:  func(delta string) { streamed = append(streamed, delta) },
		OnTool:  func(call ToolCall, _ string, _ error) { calls = append(calls, call) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(streamed, "|") != "查|一下|完成" {
		t.Fatalf("deltas: %q", streamed)
	}
	if len(calls) != 1 || calls[0].ID != "call_1" || calls[0].Function.Name != "echo" ||
		calls[0].Function.Arguments != `{"text":"甲"}` {
		t.Fatalf("calls: %+v", calls)
	}
	if result.Text != "完成" || result.Steps != 2 {
		t.Fatalf("result: %+v", result)
	}
	// The loop feeds each tool's answer back under the call id it belongs to.
	last := result.Messages[len(result.Messages)-2]
	if last.Role != "tool" || last.ToolCallID != "call_1" || last.Content != `{"echoed":"甲"}` {
		t.Fatalf("tool message: %+v", last)
	}
}

func TestChatClientRejectsTruncatedLengthFinishReason(t *testing.T) {
	var seenEffort string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream          bool   `json:"stream"`
			ReasoningEffort string `json:"reasoning_effort"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		seenEffort = req.ReasoningEffort
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"截断到半句"},"finish_reason":"length"}]}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"截断到半句"}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"length"}]}`)
	}))
	defer server.Close()

	client := newChatClient(server.URL+"/v1", "", "group/ds-flash")
	client.ReasoningEffort = "low"

	reply, err := client.Complete(context.Background(), []ChatMessage{{Role: "user", Content: "hi"}})
	if !errors.Is(err, errModelOutputTruncated) {
		t.Fatalf("Complete expected errModelOutputTruncated, got reply=%+v err=%v", reply, err)
	}
	if seenEffort != "low" {
		t.Fatalf("reasoning_effort = %q, want low", seenEffort)
	}

	_, err = client.RunToolLoop(context.Background(), []ChatMessage{{Role: "user", Content: "hi"}}, nil, toolLoopOptions{})
	if !errors.Is(err, errModelOutputTruncated) {
		t.Fatalf("RunToolLoop expected errModelOutputTruncated, got err=%v", err)
	}
}

func fmtSSE(w http.ResponseWriter, payload string) {
	_, _ = w.Write([]byte("data: " + payload + "\n\n"))
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func TestRunToolLoopStopsAtMaxStepAndRejectsUnknownTools(t *testing.T) {
	step := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		step++
		var req struct {
			Messages []ChatMessage
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "text/event-stream")
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"missing","arguments":"{}"}}]}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"再试"}}]}`)
		fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"tool_calls"}]}`)
	}))
	defer server.Close()
	client := newChatClient(server.URL+"/v1", "", "test/chat")
	var outputs []string
	result, err := client.RunToolLoop(context.Background(), []ChatMessage{{Role: "user", Content: "go"}}, nil, toolLoopOptions{
		MaxStep: 3,
		OnTool:  func(_ ToolCall, output string, _ error) { outputs = append(outputs, output) },
	})
	if err != nil {
		t.Fatal(err)
	}
	// The loop stops after MaxStep asks, not when the model runs out of tools.
	if result.Steps != 3 || step != 3 || len(outputs) != 3 || !result.Exhausted {
		t.Fatalf("steps=%d requests=%d outputs=%d exhausted=%v", result.Steps, step, len(outputs), result.Exhausted)
	}
	if !strings.Contains(outputs[0], "没有名为 missing 的工具") {
		t.Fatalf("unknown tool answer: %q", outputs[0])
	}
}

func TestReadChatStreamRejectsPrematureEOF(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		// Stream drops mid-response without finish_reason or [DONE].
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"半截内容"}}]}`)
	}))
	defer server.Close()
	client := newChatClient(server.URL+"/v1", "", "test/chat")
	_, err := client.RunToolLoop(context.Background(), []ChatMessage{{Role: "user", Content: "go"}}, nil, toolLoopOptions{})
	if !errors.Is(err, errStreamPrematureEOF) {
		t.Fatalf("expected errStreamPrematureEOF on truncated SSE stream, got %v", err)
	}
}

func TestRunToolLoopHonoursCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmtSSE(w, `{"choices":[{"index":0,"delta":{"content":"慢"}}]}`)
		time.Sleep(2 * time.Second)
	}))
	defer server.Close()
	client := newChatClient(server.URL+"/v1", "", "test/chat")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := client.RunToolLoop(ctx, []ChatMessage{{Role: "user", Content: "go"}}, nil, toolLoopOptions{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancellation waited %v", elapsed)
	}
}

func TestJevDecideChoicesAndScores(t *testing.T) {
	var asked map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/systemone" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Errorf("unexpected %s %q", r.URL.Path, r.Header.Get("Authorization"))
		}
		var req struct {
			Model     string
			State     map[string]string
			Questions map[string]JevQuestion
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		asked = map[string]any{"model": req.Model, "state": req.State, "questions": req.Questions}
		_, _ = w.Write([]byte(`{"model":"jev-1.14.0","answers":{
			"intent":{"type":"choice","choice":"work","probabilities":{"work":0.9,"fun":0.1}},
			"effort":{"type":"score","score":2.4}}}`))
	}))
	defer server.Close()
	client := newJevClient(server.URL+"/v1/systemone", "fixture")
	result, err := client.Decide(context.Background(), map[string]string{"message": "refactor"},
		map[string]JevQuestion{
			"intent": JevChoice("是什么意图", map[string]string{"work": "工作", "fun": "娱乐"}),
			"effort": JevScore("多难", []string{"low", "high"}),
		})
	if err != nil {
		t.Fatal(err)
	}
	if asked["model"] != defaultJevModel {
		t.Fatalf("model: %v", asked["model"])
	}
	if result.Model != "jev-1.14.0" || result.Answers["intent"].Choice != "work" ||
		result.Answers["intent"].Certainty() != 0.9 || !result.Answers["effort"].HasScore() ||
		result.Answers["effort"].Score != 2.4 {
		t.Fatalf("answers: %+v", result.Answers)
	}
}

func TestNewChatClientDefaultsAndEndpointDerivation(t *testing.T) {
	client := newChatClient("", "", "")
	if client.BaseURL != defaultAPIBaseURL || client.Model != defaultAgentModel || client.endpoint() != defaultAPIBaseURL+"/chat/completions" {
		t.Fatalf("defaults: %+v", client)
	}
	if got := jevEndpointOf(""); got != defaultAPIBaseURL+"/systemone" {
		t.Fatalf("default jev endpoint: %q", got)
	}
	if got := jevEndpointOf("https://api.example.com/v1/chat/completions"); got != "https://api.example.com/v1/systemone" {
		t.Fatalf("derived jev endpoint: %q", got)
	}
	if got := newChatClient("https://api.example.com/v1/", "k", "m").endpoint(); got != "https://api.example.com/v1/chat/completions" {
		t.Fatalf("custom endpoint: %q", got)
	}
}

func TestFTSQueryQuotesWordsAndDropsOperators(t *testing.T) {
	got := ftsQuery(`store.go: panic: nil map OR * (x) "quoted"`)
	want := `"store" AND "go" AND "panic" AND "nil" AND "map" AND "OR" AND "x" AND "quoted"`
	if got != want {
		t.Fatalf("match query:\n got %q\nwant %q", got, want)
	}
	if ftsQuery("   ") != "" {
		t.Fatal("blank query should not match everything")
	}
}
