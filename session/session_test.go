package session_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

type scriptedProvider struct {
	mu       sync.Mutex
	requests []agent.Request
	handler  func(agent.Request) (agent.Reply, []agent.Block)
}

func (p *scriptedProvider) Stream(
	_ context.Context, request agent.Request, emit func(agent.Block) error,
) (agent.Reply, error) {
	p.mu.Lock()
	p.requests = append(p.requests, cloneRequest(request))
	handler := p.handler
	p.mu.Unlock()

	reply, deltas := handler(request)
	for _, block := range deltas {
		if emit != nil {
			if err := emit(block); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return reply, nil
}

func (p *scriptedProvider) Requests() []agent.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]agent.Request(nil), p.requests...)
}

func cloneRequest(request agent.Request) agent.Request {
	request.Messages = append([]agent.Message(nil), request.Messages...)
	request.Tools = append([]agent.ToolSpec(nil), request.Tools...)
	return request
}

func textReply(text string) (agent.Reply, []agent.Block) {
	block := agent.Block{Type: "text", Text: text}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "stop"}, []agent.Block{block}
}

func toolReply(id, name, arguments string) (agent.Reply, []agent.Block) {
	block := agent.Block{
		Type: "tool_call", ID: id, Name: name, Arguments: json.RawMessage(arguments),
	}
	return agent.Reply{Content: []agent.Block{block}, StopReason: "tool_use"}, nil
}

func textProvider() *scriptedProvider {
	return &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		last := request.Messages[len(request.Messages)-1]
		return textReply("answer:" + last.Content[0].Text)
	}}
}

func requestContains(request agent.Request, text string) bool {
	for _, message := range request.Messages {
		for _, block := range message.Content {
			if strings.Contains(block.Text, text) {
				return true
			}
		}
	}
	return false
}

func messagesContain(messages []agent.Message, text string) bool {
	for _, message := range messages {
		for _, block := range message.Content {
			if strings.Contains(block.Text, text) {
				return true
			}
		}
	}
	return false
}

func TestForkCompactReopenAndContinue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	model := &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		last := request.Messages[len(request.Messages)-1]
		text := ""
		if len(last.Content) != 0 {
			text = last.Content[0].Text
		}
		if strings.Contains(text, "Summarize the conversation above") {
			return textReply("independent compaction summary")
		}
		return textReply("answer:" + text)
	}}
	path := filepath.Join(t.TempDir(), "conversation.jsonl")
	conversation, err := session.Open(ctx, path, session.Config{Provider: model, Model: "scripted"})
	if err != nil {
		t.Fatal(err)
	}
	if err := conversation.Prompt(ctx, "alpha"); err != nil {
		t.Fatal(err)
	}
	entries := conversation.Entries()
	if len(entries) != 2 {
		t.Fatalf("entries after first prompt = %d", len(entries))
	}
	forkBase := entries[0].ID

	if err := conversation.Prompt(ctx, "beta"); err != nil {
		t.Fatal(err)
	}
	if err := conversation.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}
	requests := model.Requests()
	compaction := requests[len(requests)-1]
	if !requestContains(compaction, "alpha") ||
		!requestContains(compaction, "Summarize the conversation above") {
		t.Fatalf("compaction request omitted retained context: %v", compaction.Messages)
	}
	if err := conversation.Prompt(ctx, "gamma"); err != nil {
		t.Fatal(err)
	}
	requests = model.Requests()
	if !requestContains(requests[len(requests)-1], "independent compaction summary") {
		t.Fatalf("post-compaction request omitted the summary: %v", requests[len(requests)-1].Messages)
	}

	if err := conversation.Fork(ctx, forkBase); err != nil {
		t.Fatal(err)
	}
	if err := conversation.Prompt(ctx, "delta"); err != nil {
		t.Fatal(err)
	}
	requests = model.Requests()
	postFork := requests[len(requests)-1]
	if requestContains(postFork, "beta") || requestContains(postFork, "gamma") ||
		requestContains(postFork, "independent compaction summary") {
		t.Fatalf("fork retained the abandoned branch or compaction: %v", postFork.Messages)
	}
	closedContext := conversation.Messages()

	reopened, err := session.Open(ctx, path, session.Config{Provider: model, Model: "scripted"})
	if err != nil {
		t.Fatal(err)
	}
	reopenedContext := reopened.Messages()
	if fmt.Sprint(reopenedContext) != fmt.Sprint(closedContext) {
		t.Fatalf("reopened branch differs:\nclosed: %v\nreopen: %v", closedContext, reopenedContext)
	}
	if err := reopened.Prompt(ctx, "epsilon"); err != nil {
		t.Fatal(err)
	}
	messages := reopened.Messages()
	if len(messages) == 0 {
		t.Fatal("reopened conversation has no messages")
	}
	last := messages[len(messages)-1]
	if last.Role != "assistant" || last.Content[0].Text != "answer:epsilon" {
		t.Fatalf("reopened conversation did not continue: %v", messages)
	}
}

type gatedTool struct {
	calls   atomic.Int32
	started chan<- struct{}
	gate    <-chan struct{}
	retired <-chan struct{}
}

func (t *gatedTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name: "changing", Description: "test tool",
		Parameters: json.RawMessage(`{"type":"object"}`),
	}
}

func (t *gatedTool) Execute(ctx context.Context, _ json.RawMessage, notify func(string)) ([]agent.Block, error) {
	t.calls.Add(1)
	if t.retired != nil {
		select {
		case <-t.retired:
		default:
			return nil, errors.New("new tool started before the old request drained")
		}
	}
	if t.started != nil {
		select {
		case t.started <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if t.gate != nil {
		select {
		case <-t.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if notify != nil {
		notify("executed")
	}
	return []agent.Block{{Type: "text", Text: t.Spec().Name}}, nil
}

func TestSetToolsDrainsPinnedRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	oldTool := &gatedTool{started: started, gate: gate}
	newTool := &gatedTool{}
	model := &scriptedProvider{handler: func(request agent.Request) (agent.Reply, []agent.Block) {
		switch countToolResults(request.Messages) {
		case 0:
			return toolReply("old-call", "changing", `{}`)
		case 1:
			return toolReply("new-call", "changing", `{}`)
		default:
			return textReply("finished")
		}
	}}
	conversation, err := session.New(session.Config{
		Provider: model, Model: "scripted", Tools: []agent.Tool{oldTool},
	})
	if err != nil {
		t.Fatal(err)
	}

	promptDone := make(chan error, 1)
	go func() { promptDone <- conversation.Prompt(ctx, "run tools") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("old tool did not start")
	}
	retired, err := conversation.SetTools([]agent.Tool{newTool})
	if err != nil {
		t.Fatal(err)
	}
	newTool.retired = retired
	select {
	case <-retired:
		t.Fatal("retirement channel closed before the pinned request finished")
	default:
	}
	close(gate)
	if err := <-promptDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-retired:
	default:
		t.Fatal("retirement channel remained open after the pinned request finished")
	}
	if oldTool.calls.Load() != 1 || newTool.calls.Load() != 1 {
		t.Fatalf("tool calls old=%d new=%d, want 1 each", oldTool.calls.Load(), newTool.calls.Load())
	}
}

func countToolResults(messages []agent.Message) int {
	count := 0
	for _, message := range messages {
		if message.Role == "tool" {
			count++
		}
	}
	return count
}

func TestStaleWriterAcrossProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "conversation.jsonl")
	stale, err := session.Open(ctx, path, session.Config{Provider: textProvider(), Model: "scripted"})
	if err != nil {
		t.Fatal(err)
	}

	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSessionWriterProcess$")
	command.Env = append(os.Environ(), "GOPI_SESSION_WRITER_DIR="+dir)
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = command.Process.Kill()
		_ = command.Wait()
	}()
	waitForFile(t, filepath.Join(dir, "child-written"))

	err = stale.Prompt(ctx, "parent-stale")
	if !errors.Is(err, session.ErrStoreConflict) {
		t.Fatalf("stale append error = %v, want ErrStoreConflict", err)
	}
	reopened, err := session.Open(ctx, path, session.Config{Provider: textProvider(), Model: "scripted"})
	if err != nil {
		t.Fatal(err)
	}
	if messages := reopened.Messages(); !messagesContain(messages, "child-first") ||
		messagesContain(messages, "parent-stale") {
		t.Fatalf("unexpected final transcript: %v", messages)
	}
}

func TestSessionWriterProcess(t *testing.T) {
	dir := os.Getenv("GOPI_SESSION_WRITER_DIR")
	if dir == "" {
		t.Skip("subprocess helper")
	}
	conversation, err := session.Open(context.Background(), filepath.Join(dir, "conversation.jsonl"),
		session.Config{Provider: textProvider(), Model: "scripted"})
	if err != nil {
		t.Fatal(err)
	}
	if err := conversation.Prompt(context.Background(), "child-first"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "child-written"), []byte("ok\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}
