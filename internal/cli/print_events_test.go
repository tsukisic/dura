package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
)

func TestCLIJSONEventsV4(t *testing.T) {
	home := connectTestHome(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected streaming path %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		case 2:
			fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"checking","tool_calls":[{"index":0,"id":"call","function":{"name":"ls","arguments":"{\"path\":\".\"}"}}]},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
		case 3:
			fmt.Fprint(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"truncated","function":{"name":"ls","arguments":"{\"path\":"}}]},"finish_reason":"length"}],"usage":{"completion_tokens":5}}`+"\n\ndata: [DONE]\n\n")
		case 4:
			fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"summary"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		case 5:
			fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"finished"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		default:
			t.Error("unexpected extra model call")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"providers": map[string]any{
		"fixture": map[string]any{
			"api": "openai-completions", "baseUrl": server.URL + "/v1",
			"models": []map[string]any{{"id": "model", "maxTokens": 128}},
		},
	}})
	out, stderr, err := runConnectTestCLI(t, t.Context(), "--offline", "--mode", "json", "--no-session", "--tools", "ls", "--model", "fixture/model", "hello")
	if err != nil || calls.Load() != 5 {
		t.Fatalf("run = %v, calls=%d, stderr=%q, events=%s", err, calls.Load(), stderr, out)
	}
	dec := json.NewDecoder(strings.NewReader(out))
	var header struct {
		Type, ID string
		Version  int
	}
	if err := dec.Decode(&header); err != nil || header.Type != "session" || header.Version != 4 || header.ID == "" {
		t.Fatalf("session header = %+v, %v", header, err)
	}
	var text, tool, toolEnd, truncated, retryStart, retryEnd, final bool
	var last agent.EventType
	for {
		var event agent.Event
		err := dec.Decode(&event)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		switch event.Type {
		case agent.EventAutoRetryStart:
			retryStart = event.Attempt == 1 && event.Error != ""
		case agent.EventAutoRetryEnd:
			retryEnd = event.Attempt == 1 && event.Error == ""
		case agent.EventMessageDelta:
			if block := event.Block; block != nil {
				text = text || block.Type == "text" && block.Text == "checking"
				tool = tool || block.ID == "call" && string(block.Arguments) == `{"path":"."}`
			}
		case agent.EventToolExecutionEnd:
			toolEnd = toolEnd || event.ToolCallID == "call" && event.Error == ""
		case agent.EventMessageEnd:
			if event.Message == nil {
				break
			}
			for _, block := range event.Message.Content {
				if block.ID == "truncated" {
					var args string
					truncated = json.Unmarshal(block.Arguments, &args) == nil && args == `{"path":`
				}
				final = final || block.Type == "text" && block.Text == "finished"
			}
		}
		last = event.Type
	}
	if !text || !tool || !toolEnd || !truncated || !retryStart || !retryEnd || !final || last != agent.EventAgentEnd {
		t.Fatalf("missing JSON events, last = %s:\n%s", last, out)
	}
}

type printEventsFixture struct {
	sdk.Conversation
	listener func(agent.Event)
	detached int
	cause    error
}

func (f *printEventsFixture) Subscribe(listener func(agent.Event)) func() {
	f.listener = listener
	return func() { f.detached++ }
}

func (f *printEventsFixture) PromptMessage(ctx context.Context, _ agent.Message) error {
	f.listener(agent.Event{Type: agent.EventMessageDelta})
	f.cause = context.Cause(ctx)
	return f.cause
}

type jsonWriterFunc func([]byte) (int, error)

func (write jsonWriterFunc) Write(data []byte) (int, error) { return write(data) }

func TestPrintCancelsOnFirstWriteError(t *testing.T) {
	failed := errors.New("output failed")
	for _, tc := range []struct {
		name   string
		write  jsonWriterFunc
		expect error
	}{
		{"short", func(data []byte) (int, error) { return len(data) - 1, nil }, io.ErrShortWrite},
		{"failure", func([]byte) (int, error) { return 0, failed }, failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &printEventsFixture{}
			writes := 0
			w := jsonWriterFunc(func(data []byte) (int, error) {
				writes++
				return tc.write(data)
			})
			err := Print(t.Context(), f, []agent.Message{{Role: "user"}}, w, true)
			f.listener(agent.Event{Type: agent.EventAgentEnd})
			if !errors.Is(err, tc.expect) || !errors.Is(f.cause, tc.expect) || writes != 1 || f.detached != 1 {
				t.Fatalf("Print = %v, cancellation = %v, writes = %d, detached = %d", err, f.cause, writes, f.detached)
			}
		})
	}
}

func TestWritePrintEventsSerializesAndDetaches(t *testing.T) {
	f := &printEventsFixture{}
	var buf bytes.Buffer
	detach := writePrintEvents(f, &buf, func(err error) { t.Error(err) })
	block := agent.Block{Type: "tool_call", Arguments: json.RawMessage(`{"path":`)}
	var group sync.WaitGroup
	for range 20 {
		group.Go(func() { f.listener(agent.Event{Type: agent.EventMessageDelta, Block: &block}) })
	}
	group.Wait()
	detach()
	detach()
	f.listener(agent.Event{Type: agent.EventAgentEnd})
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 20 || f.detached != 1 || string(block.Arguments) != `{"path":` {
		t.Fatalf("lines=%d detached=%d original arguments=%s", len(lines), f.detached, block.Arguments)
	}
	for _, line := range lines {
		var event agent.Event
		var args string
		if err := json.Unmarshal([]byte(line), &event); err != nil || event.Block == nil ||
			json.Unmarshal(event.Block.Arguments, &args) != nil || args != `{"path":` {
			t.Fatalf("invalid event %s", line)
		}
	}
}
