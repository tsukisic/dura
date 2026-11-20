package provider_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
)

func TestStreamTruncatedToolCall(t *testing.T) {
	tests := []struct {
		name   string
		api    provider.API
		path   string
		events []string
	}{
		{
			name: "responses",
			api:  provider.OpenAIResponses,
			path: "/v1/responses",
			events: []string{
				`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"nonce","arguments":""}}`,
				`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"nonce\":"}`,
				`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"function_call","id":"fc_1","call_id":"call_1","name":"nonce","arguments":"{\"nonce\":","status":"incomplete"}],"usage":{"input_tokens":10,"output_tokens":8}}}`,
			},
		},
		{
			name: "chat-completions",
			api:  provider.OpenAIChatCompletions,
			path: "/v1/chat/completions",
			events: []string{
				`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"nonce","arguments":"{\"nonce\":"}}]}}]}`,
				`{"choices":[{"index":0,"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":10,"completion_tokens":8}}`,
				`[DONE]`,
			},
		},
		{
			name: "anthropic-messages",
			api:  provider.AnthropicMessages,
			path: "/v1/messages",
			events: []string{
				`{"type":"message_start","message":{"usage":{"input_tokens":10}}}`,
				`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call_1","name":"nonce","input":{}}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"nonce\":"}}`,
				`{"type":"content_block_stop","index":0}`,
				`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":8}}`,
				`{"type":"message_stop"}`,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requests := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != test.path {
					t.Errorf("got %s %s, want POST %s", r.Method, r.URL.Path, test.path)
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				requests <- string(data)
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range test.events {
					io.WriteString(w, "data: "+event+"\n\n")
				}
			}))
			defer server.Close()

			client, err := provider.New(provider.Config{
				API: test.api, BaseURL: server.URL + "/v1", APIKey: "example-key",
			})
			if err != nil {
				t.Fatal(err)
			}
			request := agent.Request{
				Model: "model-under-test",
				Messages: []agent.Message{{
					Role:    "user",
					Content: []agent.Block{{Type: "text", Text: "Use the nonce tool."}},
				}},
				Tools: []agent.ToolSpec{{
					Name:        "nonce",
					Description: "Return a nonce.",
					Parameters:  json.RawMessage(`{"type":"object","properties":{"nonce":{"type":"string"}},"required":["nonce"]}`),
				}},
			}

			var emitted []agent.Block
			reply, err := client.Stream(context.Background(), request, func(block agent.Block) error {
				emitted = append(emitted, block)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			requestBody := <-requests
			if !strings.Contains(requestBody, `"name":"nonce"`) || !strings.Contains(requestBody, `"stream":true`) {
				t.Fatalf("request omitted the tool declaration or streaming flag: %s", requestBody)
			}
			if reply.StopReason != "length" {
				t.Fatalf("StopReason = %q, want length", reply.StopReason)
			}
			if len(reply.Content) != 1 {
				t.Fatalf("got %d reply blocks, want the truncated tool call: %+v", len(reply.Content), reply.Content)
			}
			call := reply.Content[0]
			if call.Type != "tool_call" || call.ID != "call_1" || call.Name != "nonce" {
				t.Fatalf("unexpected truncated tool call: %+v", call)
			}
			if string(call.Arguments) != `{"nonce":` {
				t.Fatalf("arguments = %s, want the partial streamed JSON", call.Arguments)
			}
			if len(emitted) != 0 {
				t.Fatalf("truncated arguments must not be emitted as a complete tool call: %+v", emitted)
			}
		})
	}
}

func TestStreamInStreamError(t *testing.T) {
	tests := []struct {
		name   string
		api    provider.API
		path   string
		events []string
		code   string
	}{
		{
			name:   "responses",
			api:    provider.OpenAIResponses,
			path:   "/v1/responses",
			events: []string{`{"type":"response.failed","response":{"status":"failed","error":{"code":"rate_limit","message":"quota exhausted"}}}`},
			code:   "rate_limit",
		},
		{
			name:   "chat-completions",
			api:    provider.OpenAIChatCompletions,
			path:   "/v1/chat/completions",
			events: []string{`{"error":{"code":"rate_limit","message":"quota exhausted"}}`},
			code:   "rate_limit",
		},
		{
			name:   "anthropic-messages",
			api:    provider.AnthropicMessages,
			path:   "/v1/messages",
			events: []string{`{"type":"error","error":{"type":"rate_limit","message":"quota exhausted"}}`},
			code:   "rate_limit",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range test.events {
					io.WriteString(w, "data: "+event+"\n\n")
				}
			}))
			defer server.Close()

			client, err := provider.New(provider.Config{API: test.api, BaseURL: server.URL + "/v1"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.Stream(context.Background(), agent.Request{Model: "model-under-test"}, nil)
			if err == nil {
				t.Fatal("Stream accepted a terminal in-stream error")
			}
			var apiErr *provider.APIError
			if !errors.As(err, &apiErr) || apiErr.Code != test.code {
				t.Fatalf("error = %v, want APIError with code %q", err, test.code)
			}
		})
	}
}

func TestStreamEOFBeforeTerminalEvent(t *testing.T) {
	tests := []struct {
		name   string
		api    provider.API
		path   string
		events []string
	}{
		{
			name:   "responses",
			api:    provider.OpenAIResponses,
			path:   "/v1/responses",
			events: []string{`{"type":"response.created","response":{"status":"in_progress"}}`},
		},
		{
			name:   "chat-completions",
			api:    provider.OpenAIChatCompletions,
			path:   "/v1/chat/completions",
			events: []string{`{"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}`},
		},
		{
			name: "anthropic-messages",
			api:  provider.AnthropicMessages,
			path: "/v1/messages",
			events: []string{
				`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}`,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range test.events {
					io.WriteString(w, "data: "+event+"\n\n")
				}
			}))
			defer server.Close()

			client, err := provider.New(provider.Config{API: test.api, BaseURL: server.URL + "/v1"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.Stream(context.Background(), agent.Request{Model: "model-under-test"}, nil)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("error = %v, want EOF before completion", err)
			}
		})
	}
}
