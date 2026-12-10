package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type queuedInputSession interface {
	sdk.Conversation
	FollowUpMessage(agent.Message) error
	Queue(context.Context, bool) (sdk.Queue, error)
}

func testQueuedInputEngines(t *testing.T, test func(*testing.T, func(context.Context, agent.Provider) queuedInputSession)) {
	t.Helper()
	t.Run("durable", func(t *testing.T) {
		test(t, func(ctx context.Context, provider agent.Provider) queuedInputSession {
			s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: provider, Model: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		})
	})
}

func awaitQueuedInput[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func queuedUserMessage(text string) agent.Message {
	return agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}}
}

func TestAcceptedQueuedInput(t *testing.T) {
	testQueuedInputEngines(t, func(t *testing.T, open func(context.Context, agent.Provider) queuedInputSession) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		entered, release := make(chan struct{}), make(chan struct{})
		var unblock sync.Once
		defer unblock.Do(func() { close(release) })
		model := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			if len(req.Messages) == 1 {
				close(entered)
				<-release
			}
			return textReply("ok")
		}}
		s := open(ctx, model)
		prompt := make(chan error, 1)
		go func() { prompt <- s.PromptMessage(ctx, queuedUserMessage("start")) }()
		awaitQueuedInput(t, ctx, entered)
		if err := s.Steer("steer"); err != nil {
			t.Fatal(err)
		}
		follow := queuedUserMessage("follow")
		follow.Content = append(follow.Content, agent.Block{Type: "image", MIMEType: "image/png", Data: "AQ=="})
		if err := s.FollowUpMessage(follow); err != nil {
			t.Fatal(err)
		}
		queue, err := s.Queue(ctx, false)
		if err != nil || !slices.Equal(queue.Steering, []string{"steer"}) || !slices.Equal(queue.FollowUp, []string{"follow"}) {
			t.Fatalf("queue = %+v, %v", queue, err)
		}
		unblock.Do(func() { close(release) })
		if err := awaitQueuedInput(t, ctx, prompt); err != nil {
			t.Fatal(err)
		}
		var inputs []string
		for _, msg := range s.Messages() {
			if msg.Role == "user" {
				inputs = append(inputs, msg.Content[0].Text)
				if msg.Content[0].Text == "follow" && !reflect.DeepEqual(msg.Content[1:], follow.Content[1:]) {
					t.Fatalf("follow-up attachment = %+v", msg.Content)
				}
			}
		}
		if !slices.Equal(inputs, []string{"start", "steer", "follow"}) {
			t.Fatalf("inputs = %v", inputs)
		}
		if err := s.FollowUp("idle"); !errors.Is(err, sdk.ErrIdle) {
			t.Fatalf("idle input = %v", err)
		}
	})
}

func TestQueuedInputSurvivesParkedReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	model := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		if len(req.Messages) == 1 {
			return durableReply("park"), nil
		}
		return textReply("finished")
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"resume"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "resumed"}}}}, nil
		},
	}
	open := func(provider agent.Provider) *durablesession.Session {
		s, err := durablesession.Open(ctx, path, sdk.Config{Provider: provider, Model: "fixture", Tools: []agent.Tool{tool}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open(model)
	if err := s.Prompt(ctx, "start"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("prompt = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(model)
	if err := s.Steer("during park"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("later"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("closed"); !errors.Is(err, durable.ErrClosed) {
		t.Fatalf("admission after close = %v", err)
	}
	s = open(model)
	queue, err := s.Queue(ctx, false)
	if err != nil || !slices.Equal(queue.Steering, []string{"during park"}) || !slices.Equal(queue.FollowUp, []string{"later"}) {
		t.Fatalf("reopened queue = %+v, %v", queue, err)
	}
	tasks, err := s.ToolTasks(ctx)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tool tasks = %+v, %v", tasks, err)
	}
	if _, err := s.SignalTool(ctx, tasks[0].TaskID, "resume", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	var inputs []string
	for _, msg := range s.Messages() {
		if msg.Role == "user" {
			inputs = append(inputs, msg.Content[0].Text)
		}
	}
	if !slices.Equal(inputs, []string{"start", "during park", "later"}) {
		t.Fatalf("recovered inputs = %v", inputs)
	}
}

func TestQueuedMessageBackwardCompatUnmarshal(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	legacy := []byte(`[{"role":"user","content":[{"type":"text","text":"old-format"}]}]`)
	var got []durablesession.QueuedMessage
	if err := json.Unmarshal(legacy, &got); err != nil {
		t.Fatalf("unmarshal legacy []agent.Message: %v", err)
	}
	if len(got) != 1 || got[0].Role != "user" || got[0].Content[0].Text != "old-format" || got[0].OnAbort != "" {
		t.Fatalf("unexpected legacy decode: %+v", got)
	}

	// Verify flat JSON encoding so older v7 binaries decoding []agent.Message still
	// read valid Role and Content cleanly on downgrade/rollback.
	encoded, err := json.Marshal([]durablesession.QueuedMessage{
		{Message: queuedUserMessage("flat-normal")},
		{Message: queuedUserMessage("flat-kept"), OnAbort: durablesession.QueueOnAbortKeep},
	})
	if err != nil {
		t.Fatalf("marshal flat []QueuedMessage: %v", err)
	}
	var asLegacy []agent.Message
	if err := json.Unmarshal(encoded, &asLegacy); err != nil {
		t.Fatalf("older v7 []agent.Message decode failed: %v", err)
	}
	if len(asLegacy) != 2 || asLegacy[0].Role != "user" || asLegacy[0].Content[0].Text != "flat-normal" ||
		asLegacy[1].Role != "user" || asLegacy[1].Content[0].Text != "flat-kept" {
		t.Fatalf("older v7 decode mismatch: %+v", asLegacy)
	}

	// Round-trip flat JSON with onAbort="keep" into []QueuedMessage.
	got = nil
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatalf("unmarshal flat []QueuedMessage: %v", err)
	}
	if len(got) != 2 || got[0].OnAbort != "" || got[1].OnAbort != durablesession.QueueOnAbortKeep || got[1].Content[0].Text != "flat-kept" {
		t.Fatalf("unexpected flat round-trip decode: %+v", got)
	}

	// Legacy wrapper form still decodes cleanly if encountered.
	nested := []byte(`[{"message":{"role":"user","content":[{"type":"text","text":"kept"}]},"onAbort":"keep"}]`)
	got = nil
	if err := json.Unmarshal(nested, &got); err != nil {
		t.Fatalf("unmarshal nested []QueuedMessage: %v", err)
	}
	if len(got) != 1 || got[0].Content[0].Text != "kept" || got[0].OnAbort != durablesession.QueueOnAbortKeep {
		t.Fatalf("unexpected nested decode: %+v", got)
	}
}

func TestFailedTurnRetainsQueueAndResumeConsumes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	entered, release := make(chan struct{}), make(chan struct{})
	var call atomic.Int32
	model := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		n := call.Add(1)
		if n == 1 {
			close(entered)
			<-release
			return agent.Reply{StopReason: "error"}, nil
		}
		return textReply("ok-after-failure")
	}}
	s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: model, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "failing turn") }()
	awaitQueuedInput(t, ctx, entered)

	if err := s.Steer("retained steer"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("retained followup"); err != nil {
		t.Fatal(err)
	}
	close(release)

	if err := awaitQueuedInput(t, ctx, done); err == nil {
		t.Fatal("expected first turn to fail")
	}
	if s.HasPending() {
		t.Fatal("expected session idle after failed turn")
	}
	queue, err := s.Queue(ctx, false)
	if err != nil || !slices.Equal(queue.Steering, []string{"retained steer"}) || !slices.Equal(queue.FollowUp, []string{"retained followup"}) {
		t.Fatalf("queue after failed turn = %+v, %v", queue, err)
	}

	// Resume on an idle session with retained queued inputs MUST consume and run them.
	if err := s.Resume(ctx); err != nil {
		t.Fatalf("Resume retained queue: %v", err)
	}
	queue, err = s.Queue(ctx, false)
	if err != nil || len(queue.Steering) != 0 || len(queue.FollowUp) != 0 {
		t.Fatalf("queue after Resume = %+v, %v", queue, err)
	}
	var users []string
	for _, m := range s.Messages() {
		if m.Role == "user" {
			users = append(users, m.Content[0].Text)
		}
	}
	if !slices.Equal(users, []string{"failing turn", "retained steer", "retained followup"}) {
		t.Fatalf("user messages after Resume = %v", users)
	}
}

func TestAbortPrunesNormalQueueAndRetainsKeepEntries(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	entered := make(chan struct{})
	var call atomic.Int32
	model := providerFunc(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if call.Add(1) == 1 {
			close(entered)
			<-callCtx.Done()
			return agent.Reply{}, callCtx.Err()
		}
		reply, _ := textReply("kept-handled")
		return reply, nil
	})
	s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: model, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "to be aborted") }()
	awaitQueuedInput(t, ctx, entered)

	if err := s.Steer("drop steer"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("drop followup"); err != nil {
		t.Fatal(err)
	}
	if err := s.SteerKeep(queuedUserMessage("keep steer")); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUpKeep(queuedUserMessage("keep followup")); err != nil {
		t.Fatal(err)
	}

	s.Abort()
	if err := awaitQueuedInput(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on Abort, got %v", err)
	}

	queue, err := s.Queue(ctx, false)
	if err != nil || !slices.Equal(queue.Steering, []string{"keep steer"}) || !slices.Equal(queue.FollowUp, []string{"keep followup"}) {
		t.Fatalf("queue after Abort = %+v, %v", queue, err)
	}

	// Next Prompt consumes retained keep entries as well as the new prompt.
	if err := s.Prompt(ctx, "fresh prompt"); err != nil {
		t.Fatalf("Prompt after Abort: %v", err)
	}
	var users []string
	for _, m := range s.Messages() {
		if m.Role == "user" {
			users = append(users, m.Content[0].Text)
		}
	}
	if !slices.Equal(users, []string{"to be aborted", "fresh prompt", "keep steer", "keep followup"}) {
		t.Fatalf("user messages after fresh Prompt = %v", users)
	}
}

func TestParkedAbortCancelsPersistedGenerationAndRetainsKeep(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	path := filepath.Join(t.TempDir(), "parked-abort.sqlite")
	var call atomic.Int32
	model := &scriptedProvider{handler: func(_ agent.Request) (agent.Reply, []agent.Block) {
		if call.Add(1) == 1 {
			return durableReply("park"), nil
		}
		return textReply("after-parked-abort")
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "done"}}}}, nil
		},
	}

	s, err := durablesession.Open(ctx, path, sdk.Config{Provider: model, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Prompt(ctx, "park me"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked, got %v", err)
	}
	if s.Busy() || !s.HasPending() {
		t.Fatalf("expected parked state (Busy=false, HasPending=true), got Busy=%t HasPending=%t", s.Busy(), s.HasPending())
	}

	if err := s.Steer("drop-while-parked"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUpKeep(queuedUserMessage("keep-while-parked")); err != nil {
		t.Fatal(err)
	}

	// Call Abort() directly while parked (s.active == nil && s.pending != 0).
	s.Abort()

	// Verify non-keep entry was pruned immediately and keep entry survived.
	queue, err := s.Queue(ctx, false)
	if err != nil || len(queue.Steering) != 0 || !slices.Equal(queue.FollowUp, []string{"keep-while-parked"}) {
		t.Fatalf("queue after parked Abort = %+v, %v", queue, err)
	}

	// A single Resume() settles the pre-aborted parked generation and immediately
	// runs the preserved keep-while-parked entry without requiring a second call.
	if err := s.Resume(ctx); err != nil {
		t.Fatalf("Resume after parked Abort = %v, want nil (settle + run keep queue)", err)
	}
	if s.HasPending() {
		t.Fatal("expected HasPending=false after keep entry settled")
	}
	var users []string
	for _, m := range s.Messages() {
		if m.Role == "user" {
			users = append(users, m.Content[0].Text)
		}
	}
	if !slices.Equal(users, []string{"park me", "keep-while-parked"}) {
		t.Fatalf("final user messages = %v", users)
	}
}

func TestParkedAbortFollowedBySinglePromptRunsFreshInput(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	path := filepath.Join(t.TempDir(), "parked-abort-prompt.sqlite")
	var call atomic.Int32
	model := &scriptedProvider{handler: func(_ agent.Request) (agent.Reply, []agent.Block) {
		if call.Add(1) == 1 {
			return durableReply("park"), nil
		}
		return textReply("fresh-reply")
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "done"}}}}, nil
		},
	}

	s, err := durablesession.Open(ctx, path, sdk.Config{Provider: model, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "park me"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked, got %v", err)
	}
	s.Abort()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen across restart and issue a single Prompt: it must settle the aborted
	// parked generation and run the fresh prompt in one call.
	s2, err := durablesession.Open(ctx, path, sdk.Config{Provider: model, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()

	if err := s2.Prompt(ctx, "fresh after parked abort"); err != nil {
		t.Fatalf("Prompt after parked Abort = %v, want nil", err)
	}
	var users []string
	for _, m := range s2.Messages() {
		if m.Role == "user" {
			users = append(users, m.Content[0].Text)
		}
	}
	if !slices.Equal(users, []string{"park me", "fresh after parked abort"}) {
		t.Fatalf("user messages = %v", users)
	}
}

func TestParkedAbortWithoutKeepReturnsCanceled(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	path := filepath.Join(t.TempDir(), "parked-abort-nokeep.sqlite")
	model := &scriptedProvider{handler: func(_ agent.Request) (agent.Reply, []agent.Block) {
		return durableReply("park"), nil
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(_ context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
		},
	}

	s, err := durablesession.Open(ctx, path, sdk.Config{Provider: model, Model: "fixture", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Prompt(ctx, "park me"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked, got %v", err)
	}
	s.Abort()
	if err := s.Resume(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Resume after parked Abort without keep = %v, want context.Canceled", err)
	}
	if s.HasPending() {
		t.Fatal("expected HasPending=false after canceled parked generation settled")
	}
}

type providerFunc func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (fn providerFunc) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return fn(ctx, req, emit)
}
