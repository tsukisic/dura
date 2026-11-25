package durablesession_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/session"
)

type queuedInputSession interface {
	sdk.Conversation
	FollowUpMessage(agent.Message) error
	Queue(context.Context, bool) (sdk.Queue, error)
}

func testQueuedInputEngines(t *testing.T, test func(*testing.T, func(context.Context, agent.Provider) queuedInputSession)) {
	t.Helper()
	t.Run("ordinary", func(t *testing.T) {
		test(t, func(_ context.Context, provider agent.Provider) queuedInputSession {
			s, err := session.New(sdk.Config{Provider: provider, Model: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			return s
		})
	})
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
