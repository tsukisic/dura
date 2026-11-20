package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
)

type historyProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p historyProvider) Stream(ctx context.Context, r agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, r, emit)
}

func historyReply(text string) agent.Reply {
	return agent.Reply{Content: []agent.Block{{Type: "text", Text: text}}, StopReason: "stop"}
}

func historyTexts(messages []agent.Message) []string {
	var texts []string
	for _, message := range messages {
		var parts []string
		for _, block := range message.Content {
			parts = append(parts, block.Text)
		}
		texts = append(texts, message.Role+":"+strings.Join(parts, ""))
	}
	return texts
}

func TestLegacyLinearHistoryForkAndCompactReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	legacy := []agent.Message{textMessage("user", "old question"), textMessage("assistant", "old answer")}
	seedLinearHistory(t, ctx, path, legacy)
	var requests []agent.Request
	config := session.Config{Model: "test", Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		requests = append(requests, r)
		if r.System == "You summarize conversation history for continuity." {
			return historyReply("old question summarized"), nil
		}
		return historyReply("new answer"), nil
	})}
	s := openHistoryTest(t, path, config)
	if s.Head() != "2" || !reflect.DeepEqual(s.Messages(), legacy) {
		t.Fatalf("legacy restore head=%q messages=%+v", s.Head(), s.Messages())
	}
	entries := s.Entries()
	if entries[0].ID != "1" || entries[1].ParentID != "1" || entries[1].StopReason != "stop" || entries[1].Usage.Output != 8 {
		t.Fatalf("legacy entry metadata = %+v", entries)
	}
	if err := s.Fork(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	fork := s.Head()
	if fork == "1" || s.Entries()[2].ParentID != "1" {
		t.Fatalf("fork head %q, entries %+v", fork, s.Entries())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openHistoryTest(t, path, config)
	if s.Head() != fork || !reflect.DeepEqual(s.Messages(), legacy[:1]) {
		t.Fatalf("fork restore head=%q context=%+v", s.Head(), s.Messages())
	}
	if err := s.Prompt(ctx, "new question"); err != nil {
		t.Fatal(err)
	}
	if got, want := historyTexts(requests[0].Messages), []string{"user:old question", "user:new question"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("branch request context = %v, want %v", got, want)
	}
	branchTip := s.Head()

	// Run the same compaction over the same branch context in the JSONL engine.
	ordinary, err := session.Open(ctx, filepath.Join(t.TempDir(), "session.jsonl"), config)
	if err != nil {
		t.Fatal(err)
	}
	if err := ordinary.Prompt(ctx, "old question"); err != nil {
		t.Fatal(err)
	}
	if err := ordinary.Fork(ctx, ordinary.Entries()[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := ordinary.Prompt(ctx, "new question"); err != nil {
		t.Fatal(err)
	}
	if err := ordinary.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}
	compacted := s.Head()
	entries = s.Entries()
	entry := entries[len(entries)-1]
	if entry.Type != session.EntryCompaction || entry.ParentID != branchTip || entry.Compaction.FirstKeptID != entries[3].ID {
		t.Fatalf("compaction entry = %+v, compaction = %+v", entry, entry.Compaction)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openHistoryTest(t, path, config)
	expected := ordinary.Messages()
	if s.Head() != compacted || !reflect.DeepEqual(s.Messages(), expected) {
		t.Fatalf("compact restore head=%q context=%v, want %v", s.Head(), historyTexts(s.Messages()), historyTexts(expected))
	}
	if err := s.Prompt(ctx, "after reopen"); err != nil {
		t.Fatal(err)
	}
	want := append(expected, textMessage("user", "after reopen"))
	if got := requests[len(requests)-1].Messages; !reflect.DeepEqual(got, want) {
		t.Fatalf("model context after reopen = %v, want %v", historyTexts(got), historyTexts(want))
	}
	if err := s.Fork(ctx, "2"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s.Messages(), legacy) {
		t.Fatalf("restored sibling context = %+v, want %+v", s.Messages(), legacy)
	}
}

func seedLinearHistory(t *testing.T, ctx context.Context, path string, messages []agent.Message) {
	t.Helper()
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	err = rt.Transaction(ctx, func(tx *durable.Tx) error {
		for i, message := range messages {
			record := struct {
				Message    agent.Message `json:"message"`
				StopReason string        `json:"stopReason"`
				Usage      agent.Usage   `json:"usage"`
			}{message, "stop", agent.Usage{Output: 8}}
			if err := tx.PutDocument(messageDocument(i+1), record); err != nil {
				return err
			}
		}
		return tx.PutDocument(stateDocument, map[string]int{"count": len(messages)})
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
}

func openHistoryTest(t *testing.T, path string, config session.Config) *Session {
	t.Helper()
	s, err := Open(t.Context(), path, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

type historyTool struct{ calls int }

func (t *historyTool) Spec() agent.ToolSpec { return agent.ToolSpec{Name: "history_tool"} }

func (t *historyTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	t.calls++
	return []agent.Block{{Type: "text", Text: "tool result"}}, nil
}

func TestForkInsideToolTurnPreservesModelProtocol(t *testing.T) {
	ctx := t.Context()
	tool := &historyTool{}
	var requests []agent.Request
	config := session.Config{
		Model: "test",
		Tools: []agent.Tool{tool},
		Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			requests = append(requests, r)
			if len(requests) == 1 {
				return agent.Reply{Content: []agent.Block{{
					Type: "tool_call", ID: "one", Name: tool.Spec().Name, Arguments: json.RawMessage(`{}`),
				}}, StopReason: "tool_use"}, nil
			}
			return historyReply("answer"), nil
		}),
	}
	path := filepath.Join(t.TempDir(), "session.sqlite")
	s := openHistoryTest(t, path, config)
	if err := s.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if err := s.Fork(ctx, s.Entries()[1].ID); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openHistoryTest(t, path, config)
	if err := s.Prompt(ctx, "forked"); err != nil {
		t.Fatal(err)
	}
	messages := requests[len(requests)-1].Messages
	if len(messages) != 4 || messages[2].Role != "tool" || messages[2].ToolCallID != "one" || !messages[2].IsError {
		t.Fatalf("forked tool history = %+v", messages)
	}
	if tool.calls != 1 {
		t.Fatalf("tool executed %d times, want 1", tool.calls)
	}
}

func TestConversationConfigurationAppliesToNextRequest(t *testing.T) {
	type configurableConversation interface {
		Prompt(context.Context, string) error
		Model() string
		SetModel(string) error
		SetSystemPrompt(string)
	}
	for _, engine := range []string{"jsonl", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			var requests []agent.Request
			var conversation configurableConversation
			cfg := session.Config{Model: "first", System: "old instructions", Provider: historyProvider(
				func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
					requests = append(requests, r)
					if len(requests) == 1 {
						if err := conversation.SetModel("second"); err != nil {
							return agent.Reply{}, err
						}
						conversation.SetSystemPrompt("new instructions")
					}
					return historyReply("answer"), nil
				},
			)}
			if engine == "jsonl" {
				s, err := session.Open(t.Context(), filepath.Join(t.TempDir(), "session.jsonl"), cfg)
				if err != nil {
					t.Fatal(err)
				}
				conversation = s
			} else {
				conversation = openHistoryTest(t, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
			}
			if got := conversation.Model(); got != "first" {
				t.Fatalf("initial Model() = %q", got)
			}
			for _, prompt := range []string{"one", "two"} {
				if err := conversation.Prompt(t.Context(), prompt); err != nil {
					t.Fatal(err)
				}
			}
			if got := conversation.Model(); got != "second" {
				t.Fatalf("updated Model() = %q", got)
			}
			if requests[0].Model != "first" || requests[0].System != "old instructions" ||
				requests[1].Model != "second" || requests[1].System != "new instructions" {
				t.Fatalf("request configuration = %+v", requests)
			}
		})
	}
}

func TestReopenKeepsCheckpointModelAndLaterSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.sqlite")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	requests := make(chan string, 3)
	cfg := session.Config{
		Model: "first:high",
		Provider: historyProvider(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			requests <- req.Model
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}),
	}
	s := openHistoryTest(t, path, cfg)
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "checkpoint") }()
	if got := <-requests; got != "first:high" {
		t.Fatalf("original request used %q", got)
	}
	if err := s.SetModel("second:low"); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted prompt error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Model = "launch/default"
	cfg.Provider = historyProvider(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		requests <- req.Model
		return historyReply("answer"), nil
	})
	s = openHistoryTest(t, path, cfg)
	if !s.HasPending() || s.Model() != "second:low" {
		t.Fatalf("reopened pending=%v model=%q", s.HasPending(), s.Model())
	}
	if err := s.Resume(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got != "first:high" {
		t.Fatalf("checkpoint request used %q", got)
	}
	if got := session.BranchModel(s.Entries(), s.Head()); got != "second:low" {
		t.Fatalf("settled branch recorded model %q", got)
	}
	if err := s.Prompt(t.Context(), "next"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got != "second:low" {
		t.Fatalf("new request used %q", got)
	}
}
