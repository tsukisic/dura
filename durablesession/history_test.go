package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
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

func TestNativeEntriesHistoryForkAndCompactReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	seeded := []transcript.Entry{
		{ID: "1", Type: transcript.EntryMessage, Time: time.Now().UTC(),
			Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "old question"}}}},
		{ID: "2", ParentID: "1", Type: transcript.EntryMessage, Time: time.Now().UTC(),
			StopReason: "stop", Usage: &agent.Usage{Output: 8},
			Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "old answer"}}}},
	}
	legacy := []agent.Message{textMessage("user", "old question"), textMessage("assistant", "old answer")}
	var requests []agent.Request
	config := sdk.Config{Model: "test", Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		requests = append(requests, r)
		if r.System == "You summarize conversation history for continuity." {
			return historyReply("old question summarized"), nil
		}
		return historyReply("new answer"), nil
	})}
	if err := SeedTranscript(ctx, path, config, seeded); err != nil {
		t.Fatal(err)
	}
	s := openHistoryTest(t, path, config)
	if s.Head() != "2" || !reflect.DeepEqual(s.Messages(), legacy) {
		t.Fatalf("native restore head=%q messages=%+v", s.Head(), s.Messages())
	}
	entries := s.Entries()
	if entries[0].ID != "1" || entries[1].ParentID != "1" || entries[1].StopReason != "stop" || entries[1].Usage.Output != 8 {
		t.Fatalf("native entry metadata = %+v", entries)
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

	if err := s.Compact(ctx, 2); err != nil {
		t.Fatal(err)
	}
	compacted := s.Head()
	entries = s.Entries()
	entry := entries[len(entries)-1]
	if entry.Type != transcript.EntryCompaction || entry.ParentID != branchTip || entry.Compaction.FirstKeptID != entries[3].ID {
		t.Fatalf("compaction entry = %+v, compaction = %+v", entry, entry.Compaction)
	}
	expected := s.Messages()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openHistoryTest(t, path, config)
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

func TestSQLiteHistoryEditsPublishCommittedProjection(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	cfg := sdk.Config{Model: "default", Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if r.Model != "new" || len(r.Tools) != 0 {
			t.Fatalf("summary request = %+v", r)
		}
		return historyReply("recap"), nil
	})}
	root := transcript.MessageEntry(textMessage("user", "question"))
	root.ID, root.Model = "root", "old"
	draft := transcript.MessageEntry(textMessage("user", "edit me"))
	draft.ID, draft.ParentID = "draft", root.ID
	answer := transcript.MessageEntry(textMessage("assistant", "answer"))
	answer.ID, answer.ParentID, answer.Model = "answer", root.ID, "new"
	if err := SeedTranscript(ctx, path, cfg, []transcript.Entry{root, draft, answer}); err != nil {
		t.Fatal(err)
	}
	s := openHistoryTest(t, path, cfg)
	var events []agent.EventType
	s.Subscribe(func(event agent.Event) {
		events = append(events, event.Type)
		saved, err := ReadTranscript(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		tip := saved[len(saved)-1]
		if s.Busy() || tip.ID != s.Head() || tip.ID != event.EntryID || tip.Time.IsZero() || event.Error != "" {
			t.Fatalf("event %+v, persisted tip %+v, cached head %q, busy %t", event, tip, s.Head(), s.Busy())
		}
		tree, err := transcript.NewTree(ctx, saved)
		if err != nil || !reflect.DeepEqual(tree.Messages(), s.Messages()) || tree.Model() != s.Model() {
			t.Fatalf("invalid cached projection after %q: %v", event.Type, err)
		}
		if event.Type == agent.EventMessageEnd && !reflect.DeepEqual(event.Message, tip.Message) {
			t.Fatalf("message event %+v differs from persisted message %+v", event.Message, tip.Message)
		}
	})
	if err := s.RecordBash(ctx, transcript.BashRecord{Command: "pwd", BashResult: transcript.BashResult{Output: "/example"}}); err != nil {
		t.Fatal(err)
	}
	bashHead := s.Head()
	if got := historyTexts(s.Messages()); !reflect.DeepEqual(got, []string{"user:question", "assistant:answer", "user:Ran `pwd`\n/example"}) {
		t.Fatalf("bash projection = %v", got)
	}
	if got, err := s.NavigateTree(ctx, draft.ID, transcript.TreeOptions{Summarize: true}); err != nil || got != "edit me" || s.Model() != "old" {
		t.Fatalf("navigate draft %q, model %q, error %v", got, s.Model(), err)
	}
	entries := s.Entries()
	branch := entries[len(entries)-1]
	if branch.ParentID != root.ID || branch.BranchSummary == nil || branch.BranchSummary.FromID != bashHead {
		t.Fatalf("summary branch = %+v", branch)
	}
	if err := s.Fork(ctx, answer.ID); err != nil {
		t.Fatal(err)
	}
	if got := historyTexts(s.Messages()); !reflect.DeepEqual(got, []string{"user:question", "assistant:answer"}) || s.Model() != "new" {
		t.Fatalf("fork projection = %v, model = %q", got, s.Model())
	}
	want := []agent.EventType{agent.EventMessageEnd, agent.EventBranchChanged, agent.EventBranchChanged}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("history events = %v, want %v", events, want)
	}
}

func TestNavigateTreeRejectsChangedSQLiteHead(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	var s *Session
	cfg := sdk.Config{Model: "fixture", Provider: historyProvider(func(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readState(tx)
			if err != nil {
				return err
			}
			entry := transcript.ForkEntry("")
			entry.ID, entry.Time = "other-head", time.Now().UTC()
			state.NextModel = "queued"
			return appendEntry(tx, &state, &entry)
		})
		return historyReply("stale summary"), err
	})}
	message := transcript.MessageEntry(textMessage("user", "abandoned"))
	message.ID = "initial-head"
	if err := SeedTranscript(ctx, path, cfg, []transcript.Entry{message}); err != nil {
		t.Fatal(err)
	}
	s = openHistoryTest(t, path, cfg)
	var event agent.Event
	s.Subscribe(func(got agent.Event) { event = got })
	_, err := s.NavigateTree(ctx, "", transcript.TreeOptions{Summarize: true})
	if !errors.Is(err, transcript.ErrStoreConflict) || s.Head() != message.ID || len(s.Entries()) != 1 {
		t.Fatalf("stale navigate returned %v with cached head %q", err, s.Head())
	}
	if event.Type != agent.EventBranchChanged || event.EntryID != "" || event.Error != err.Error() {
		t.Fatalf("stale branch event = %+v", event)
	}
	state, err := s.readTaskState(ctx)
	if err != nil || state.head() != "other-head" || state.Count != 2 || state.NextModel != "queued" {
		t.Fatalf("SQLite state after conflict = %+v, error = %v", state, err)
	}
}

func openHistoryTest(t *testing.T, path string, config sdk.Config) *Session {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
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
	config := sdk.Config{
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
	var requests []agent.Request
	var conversation *Session
	cfg := sdk.Config{Model: "first", System: "old instructions", Provider: historyProvider(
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
	conversation = openHistoryTest(t, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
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
}

func TestReopenKeepsCheckpointModelAndLaterSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.sqlite")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	requests := make(chan string, 3)
	cfg := sdk.Config{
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
	if got := transcript.BranchModel(s.Entries(), s.Head()); got != "second:low" {
		t.Fatalf("settled branch recorded model %q", got)
	}
	if err := s.Prompt(t.Context(), "next"); err != nil {
		t.Fatal(err)
	}
	if got := <-requests; got != "second:low" {
		t.Fatalf("new request used %q", got)
	}
}

func TestReadSavedModelRecoversGenerationBeforeFirstTranscriptEntry(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "pending.sqlite")
	const want = "gateway/pending"
	var called bool
	config := sdk.Config{Model: "unused", Provider: historyProvider(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		called = true
		if req.Model != want {
			t.Errorf("resumed model %q, want %q", req.Model, want)
		}
		return historyReply("recovered"), nil
	})}
	s := openHistoryTest(t, path, config)
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state := persistedState{}
		_, err := s.admitSubmission(tx, &state, admission{
			submission: durable.TurnSubmission{ConversationID: durable.RootConversationID, TurnKey: "pending"},
			start:      generationStart{Request: requestState{ID: "pending", Model: want}},
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if model, err := ReadSavedModel(ctx, path, false); err != nil || model != "" {
		t.Fatalf("committed history selection = %q, %v", model, err)
	}
	model, err := ReadSavedModel(ctx, path, true)
	if err != nil || model != want {
		t.Fatalf("recoverable session selection = %q, %v", model, err)
	}
	config.Model = model
	s = openHistoryTest(t, path, config)
	if err := s.Resume(ctx); err != nil || s.HasPending() || !called {
		t.Fatalf("resume: called=%v pending=%v err=%v", called, s.HasPending(), err)
	}
}

func TestAppendRecalledContextPersistsAndParticipatesInNextTurnAndFork(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	var seen []agent.Request
	config := sdk.Config{Model: "test", Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		seen = append(seen, r)
		return historyReply("ack"), nil
	})}
	s := openHistoryTest(t, path, config)
	if err := s.Prompt(ctx, "hello"); err != nil {
		t.Fatal(err)
	}
	beforeRecallHead := s.Head()
	const memSummary = "<dura-memory>\nRemember port 8080.\n</dura-memory>"
	if err := s.AppendRecalledContext(ctx, "gateway port", memSummary); err != nil {
		t.Fatalf("AppendRecalledContext: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from SQLite and verify the recalled pair persisted and is passed to the next turn.
	s = openHistoryTest(t, path, config)
	got := historyTexts(s.Messages())
	want := []string{"user:hello", "assistant:ack", "user:/recall gateway port", "assistant:" + memSummary}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("messages after reopen = %v, want %v", got, want)
	}
	if err := s.Prompt(ctx, "what port?"); err != nil {
		t.Fatal(err)
	}
	lastReq := seen[len(seen)-1]
	wantReq := append(want, "user:what port?")
	if gotReq := historyTexts(lastReq.Messages); !reflect.DeepEqual(gotReq, wantReq) {
		t.Fatalf("next turn messages = %v, want %v", gotReq, wantReq)
	}

	// Forking back to beforeRecallHead cleanly removes the recalled pair from active branch.
	if err := s.Fork(ctx, beforeRecallHead); err != nil {
		t.Fatal(err)
	}
	if gotAfterFork := historyTexts(s.Messages()); !reflect.DeepEqual(gotAfterFork, []string{"user:hello", "assistant:ack"}) {
		t.Fatalf("messages after fork = %v", gotAfterFork)
	}
}

func TestAppendRecalledContextOnUserLeafAndForkFromConflict(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	config := sdk.Config{Model: "test", Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		return historyReply("ack"), nil
	})}
	s := openHistoryTest(t, path, config)
	if err := s.Prompt(ctx, "hello"); err != nil {
		t.Fatal(err)
	}

	snap := s.TranscriptStateSnapshot()
	if snap.Head == "" || snap.ActiveBranchID == "" || len(snap.Messages) != 2 {
		t.Fatalf("unexpected initial snapshot: head=%q branch=%q msgs=%d", snap.Head, snap.ActiveBranchID, len(snap.Messages))
	}
	userEntryID := snap.Entries[0].ID

	// ForkFrom rejects stale expectedHead.
	if err := s.ForkFrom(ctx, "stale-head", userEntryID); !errors.Is(err, transcript.ErrStoreConflict) {
		t.Fatalf("expected ErrStoreConflict for stale expectedHead, got %v", err)
	}
	// ForkFrom succeeds with exact expectedHead.
	if err := s.ForkFrom(ctx, snap.Head, userEntryID); err != nil {
		t.Fatalf("ForkFrom(exact): %v", err)
	}

	// Running AppendRecalledContext on a user leaf must append ONLY assistant
	// (never two consecutive user messages).
	const memSummary = "<dura-memory>\nUse port 8080 [m_1].\n</dura-memory>"
	if err := s.AppendRecalledContext(ctx, "port", memSummary); err != nil {
		t.Fatalf("AppendRecalledContext on user leaf: %v", err)
	}
	got := historyTexts(s.Messages())
	want := []string{"user:hello", "assistant:" + memSummary}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("messages after recall on user leaf = %v, want %v", got, want)
	}
	afterSnap := s.TranscriptStateSnapshot()
	if afterSnap.ActiveBranchID == snap.ActiveBranchID {
		t.Fatalf("expected ActiveBranchID to change after ForkFrom, still %q", afterSnap.ActiveBranchID)
	}
}

func TestOpenRejectsDivergedEntriesAndStateHead(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "diverged.sqlite")
	cfg := sdk.Config{
		Model: "fixture",
		Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			return historyReply("ok"), nil
		}),
	}
	e1 := transcript.MessageEntry(textMessage("user", "hello"))
	e1.ID = "e1"
	if err := SeedTranscript(ctx, path, cfg, []transcript.Entry{e1}); err != nil {
		t.Fatal(err)
	}

	// Append an entry directly to native entries without advancing stateDocument.
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	e2 := transcript.MessageEntry(textMessage("assistant", "rogue"))
	e2.ID = "e2"
	e2.ParentID = "e1"
	raw, err := json.Marshal(e2)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{
			ID: e2.ID, ParentID: e2.ParentID, Type: string(e2.Type), Data: raw,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(ctx, path, cfg)
	if err == nil {
		if closeErr := s.Close(); closeErr != nil {
			t.Errorf("close unexpected session: %v", closeErr)
		}
		t.Fatal("Open succeeded despite entries/stateDocument divergence, want error")
	}
}

func TestTurnEndEventCarriesReplyCost(t *testing.T) {
	ctx := t.Context()
	cost := 0.125
	var events []agent.Event
	config := sdk.Config{
		Model: "priced",
		Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			reply := historyReply("answer")
			reply.CostUSD = &cost
			return reply, nil
		}),
	}
	path := filepath.Join(t.TempDir(), "session.sqlite")
	s := openHistoryTest(t, path, config)
	s.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventTurnEnd {
			events = append(events, event)
		}
	})
	if err := s.Prompt(ctx, "question"); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("turn end events = %d, want 1", len(events))
	}
	if events[0].CostUSD == nil || *events[0].CostUSD != cost {
		t.Fatalf("turn end cost = %v, want %g", events[0].CostUSD, cost)
	}
	entries := s.Entries()
	if len(entries) == 0 || len(entries[len(entries)-1].ModelUsage) != 1 || entries[len(entries)-1].ModelUsage[0].CostUSD == nil {
		t.Fatalf("assistant entry must record the model cost: %+v", entries)
	}
}
