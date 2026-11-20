package provider_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
)

func TestStreamToolRoundTrip(t *testing.T) {
	tests := []struct {
		api      provider.API
		path     string
		auth     string
		deepseek bool
		events   []string
		replay   []string
	}{
		{
			api:  provider.OpenAIResponses,
			path: "/v1/responses",
			auth: "Authorization",
			events: []string{
				`{"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[]}}`,
				`{"type":"response.reasoning_summary_text.delta","output_index":0,"delta":"plan"}`,
				`{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"plan"}]}}`,
				`{"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":""}}`,
				`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"city\":"}`,
				`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"\"A\"}"}`,
				`{"type":"response.function_call_arguments.done","output_index":1,"arguments":"{\"city\":\"B\"}"}`,
				`{"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"plan"}],"encrypted_content":"cipher"}],"usage":{"input_tokens":20,"output_tokens":3,"input_tokens_details":{"cached_tokens":5}}}}`,
			},
			replay: []string{`"call_id":"call_1"`, `"id":"fc_1"`, `"arguments":"{\"city\":\"B\"}"`, `"type":"function_call_output"`, `"output":"found"`, `"encrypted_content":"cipher"`},
		},
		{
			api:      provider.OpenAIChatCompletions,
			path:     "/v1/chat/completions",
			auth:     "Authorization",
			deepseek: true,
			events: []string{
				`{"choices":[{"delta":{"reasoning_content":"plan"}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"city\":"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"B\"}"}}]},"finish_reason":"tool_calls"}]}`,
				`{"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":3,"prompt_cache_hit_tokens":5}}`,
				`[DONE]`,
			},
			replay: []string{`"id":"call_1"`, `"arguments":"{\"city\":\"B\"}"`, `"tool_call_id":"call_1"`, `"content":"found"`, `"reasoning_content":"plan"`, `"thinking":{"type":"enabled"}`},
		},
		{
			api:  provider.AnthropicMessages,
			path: "/v1/messages",
			auth: "X-Api-Key",
			events: []string{
				`{"type":"message_start","message":{"usage":{"input_tokens":15,"cache_read_input_tokens":5}}}`,
				`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"plan"}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"signed"}}`,
				`{"type":"content_block_stop","index":0}`,
				`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"call_1","name":"lookup","input":{}}}`,
				`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}`,
				`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"B\"}"}}`,
				`{"type":"content_block_stop","index":1}`,
				`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":3}}`,
				`{"type":"message_stop"}`,
			},
			replay: []string{`"id":"call_1"`, `"input":{"city":"B"}`, `"tool_use_id":"call_1"`, `"text":"found"`, `"signature":"signed"`},
		},
	}

	for _, test := range tests {
		t.Run(string(test.api), func(t *testing.T) {
			requests := make(chan string, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wantKey := "example-key"
				if test.auth == "Authorization" {
					wantKey = "Bearer " + wantKey
				}
				if r.Method != http.MethodPost || r.URL.Path != test.path || r.Header.Get(test.auth) != wantKey {
					t.Errorf("unexpected request method, path or key: %s %s", r.Method, r.URL.Path)
				}
				data, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				requests <- string(data)
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, ": ready\r\n\r\n")
				for _, event := range test.events {
					io.WriteString(w, "data: "+event+"\r\n\r\n")
				}
			}))
			defer server.Close()

			client, err := provider.New(provider.Config{
				API: test.api, BaseURL: server.URL + "/v1", APIKey: "example-key", DeepSeekThinking: test.deepseek,
			})
			if err != nil {
				t.Fatal(err)
			}
			req := agent.Request{
				Model: "model-under-test", System: "Use the lookup tool",
				Messages: []agent.Message{{Role: "user", Content: []agent.Block{{Type: "text", Text: "Look up B"}}}},
				Tools:    []agent.ToolSpec{{Name: "lookup", Parameters: json.RawMessage(`{"type":"object"}`)}},
			}
			var emitted []agent.Block
			reply, err := client.Stream(context.Background(), req, func(block agent.Block) error {
				emitted = append(emitted, block)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			first := <-requests
			if !strings.Contains(first, `"name":"lookup"`) || !strings.Contains(first, `"stream":true`) {
				t.Fatalf("missing tool declaration or streaming flag: %s", first)
			}
			if reply.StopReason != "tool_use" || reply.Usage != (agent.Usage{Input: 15, Output: 3, CacheRead: 5}) {
				t.Fatalf("unexpected reply metadata: %+v", reply)
			}
			if len(reply.Content) != 2 || reply.Content[0].Type != "thinking" || reply.Content[0].Text != "plan" {
				t.Fatalf("unexpected reply content: %+v", reply.Content)
			}
			call := reply.Content[1]
			if call.Type != "tool_call" || call.ID != "call_1" || call.Name != "lookup" || string(call.Arguments) != `{"city":"B"}` {
				t.Fatalf("unexpected tool call: %+v (%s)", call, call.Arguments)
			}
			if len(emitted) != 2 || emitted[0].Type != "thinking" || emitted[0].Text != "plan" ||
				emitted[1].Type != "tool_call" || string(emitted[1].Arguments) != string(call.Arguments) {
				t.Fatalf("unexpected callback blocks: %+v", emitted)
			}

			req.Messages = append(req.Messages,
				agent.Message{Role: "assistant", Content: reply.Content},
				agent.Message{Role: "tool", ToolCallID: call.ID, Content: []agent.Block{{Type: "text", Text: "found"}}},
			)
			if _, err := client.Stream(context.Background(), req, nil); err != nil {
				t.Fatal(err)
			}
			second := <-requests
			for _, snippet := range test.replay {
				if !strings.Contains(second, snippet) {
					t.Errorf("missing replay field %q in %s", snippet, second)
				}
			}
		})
	}
}
