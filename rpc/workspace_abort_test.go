package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func TestRPCAbortJSONLWorkspaceWithPendingHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	provider := recoveryProvider(func(ctx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if err := emit(agent.Block{Type: "text", Text: "started"}); err != nil {
			return agent.Reply{}, err
		}
		<-ctx.Done()
		return agent.Reply{}, ctx.Err()
	})
	w, err := workspace.Open(ctx, filepath.Join(t.TempDir(), "session.jsonl"), "session", session.Config{Provider: provider, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if tools := w.DurableTools(); tools != nil {
		t.Fatalf("JSONL workspace exposed durable controls: %T", tools)
	}

	input, commands := io.Pipe()
	events, output := io.Pipe()
	defer commands.Close()
	defer events.Close()
	done := make(chan error, 1)
	go func() {
		err := rpc.Run(ctx, w, input, output)
		_ = output.CloseWithError(err)
		done <- err
	}()
	go func() { _, _ = io.WriteString(commands, "{\"type\":\"prompt\",\"message\":\"start\"}\n") }()
	decoder := json.NewDecoder(events)
	for {
		var record rpcRecord
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["type"] == "message_update" {
			go func() { _, _ = io.WriteString(commands, "{\"id\":\"active-abort\",\"type\":\"abort\"}\n") }()
			break
		}
	}
	var ack, settled bool
	for !ack || !settled {
		var record rpcRecord
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["id"] == "active-abort" {
			ack = record["success"] == true
		}
		if record["type"] == "agent_settled" {
			settled = record["aborted"] == true
		}
	}
	_ = commands.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !w.HasPending() {
		t.Fatal("fixture must retain resumable JSONL history")
	}

	var result bytes.Buffer
	requests := `{"id":"idle-abort","type":"abort"}
{"id":"tool-tasks","type":"get_tool_tasks"}`
	if err := rpc.Run(ctx, w, strings.NewReader(requests), &result); err != nil {
		t.Fatal(err)
	}
	decoder = json.NewDecoder(&result)
	var idle, tools rpcRecord
	if err := decoder.Decode(&idle); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&tools); err != nil {
		t.Fatal(err)
	}
	if idle["success"] != true || tools["error"] != "unsupported command: get_tool_tasks" || !w.HasPending() {
		t.Fatalf("responses = %v, %v; pending = %v", idle, tools, w.HasPending())
	}
}

// delayedPromptWorkspace keeps the RPC operation active before the durable
// engine accepts the prompt.
type delayedPromptWorkspace struct {
	*workspace.Workspace
	entered chan struct{}
}

func (w delayedPromptWorkspace) PromptMessage(ctx context.Context, message agent.Message) error {
	close(w.entered)
	<-ctx.Done()
	return w.Workspace.PromptMessage(ctx, message)
}

func TestRPCAbortBeforeDurablePromptStarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	provider := recoveryProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		t.Error("canceled prompt reached the provider")
		return recoveryReply("unexpected"), nil
	})
	w, err := workspace.Open(ctx, "", "durable", session.Config{Provider: provider, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	delayed := delayedPromptWorkspace{Workspace: w, entered: make(chan struct{})}
	input, commands := io.Pipe()
	defer commands.Close()
	var output bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- rpc.Run(ctx, delayed, input, &output) }()
	if _, err := io.WriteString(commands, "{\"id\":\"prompt\",\"type\":\"prompt\",\"message\":\"cancel this\"}\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delayed.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := io.WriteString(commands, "{\"id\":\"abort\",\"type\":\"abort\"}\n"); err != nil {
		t.Fatal(err)
	}
	_ = commands.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	replies := make(map[any]rpcRecord)
	for decoder.More() {
		var record rpcRecord
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		replies[record["id"]] = record
	}
	if replies["abort"]["success"] != true || replies["prompt"]["error"] != context.Canceled.Error() ||
		len(replies) != 2 || w.HasPending() || len(w.Messages()) != 0 {
		t.Fatalf("pre-start abort produced %v, messages %v", replies, w.Messages())
	}
}
