package durablesession_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/session"
)

type queuedInputProvider struct {
	agent.Provider
	transform func(context.Context, agent.Message) (agent.Message, error)
	starts    atomic.Int32
}

func (p *queuedInputProvider) TransformInput(ctx context.Context, message agent.Message) (agent.Message, error) {
	return p.transform(ctx, message)
}

func (p *queuedInputProvider) BeforeAgentStart(_ context.Context, _ agent.AgentStart) (agent.AgentStartPatch, error) {
	p.starts.Add(1)
	return agent.AgentStartPatch{}, nil
}

type queuedInputSession interface {
	sdk.Conversation
	FollowUpMessage(agent.Message) error
	Queue(context.Context, bool) (session.Queue, error)
	SetExecution(agent.Provider, string, []agent.Tool) (<-chan struct{}, error)
}

func testQueuedInputEngines(t *testing.T, test func(*testing.T, func(context.Context, agent.Provider) queuedInputSession)) {
	t.Helper()
	t.Run("ordinary", func(t *testing.T) {
		test(t, func(_ context.Context, provider agent.Provider) queuedInputSession {
			s, err := session.New(session.Config{Provider: provider, Model: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			return s
		})
	})
	t.Run("durable", func(t *testing.T) {
		test(t, func(ctx context.Context, provider agent.Provider) queuedInputSession {
			s, err := durablesession.OpenMemory(ctx, session.Config{Provider: provider, Model: "fixture"})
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

func TestQueuedInputHooks(t *testing.T) {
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
		rejected := errors.New("input rejected")
		var transforms atomic.Int32
		p := &queuedInputProvider{Provider: model, transform: func(_ context.Context, msg agent.Message) (agent.Message, error) {
			transforms.Add(1)
			switch msg.Content[0].Text {
			case "reject":
				return msg, rejected
			case "invalid":
				msg.Role = "assistant"
			default:
				msg.Content[0].Text += "!"
			}
			return msg, nil
		}}
		s := open(ctx, p)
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
		if follow.Content[0].Text != "follow" {
			t.Fatalf("hook mutated caller input: %+v", follow)
		}
		if err := s.Steer("reject"); !errors.Is(err, rejected) {
			t.Fatalf("reject = %v", err)
		}
		if err := s.FollowUp("invalid"); err == nil {
			t.Fatal("accepted invalid transformed message")
		}
		queue, err := s.Queue(ctx, false)
		if err != nil || !slices.Equal(queue.Steering, []string{"steer!"}) || !slices.Equal(queue.FollowUp, []string{"follow!"}) {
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
				if msg.Content[0].Text == "follow!" && !reflect.DeepEqual(msg.Content[1:], follow.Content[1:]) {
					t.Fatalf("follow-up attachment = %+v", msg.Content)
				}
			}
		}
		if !slices.Equal(inputs, []string{"start!", "steer!", "follow!"}) || transforms.Load() != 5 || p.starts.Load() != 1 {
			t.Fatalf("inputs = %v, transforms = %d, before starts = %d", inputs, transforms.Load(), p.starts.Load())
		}
		if err := s.FollowUp("idle"); !errors.Is(err, session.ErrIdle) || transforms.Load() != 5 {
			t.Fatalf("idle input = %v, transforms = %d", err, transforms.Load())
		}
	})
}

func TestQueuedInputReloadAndAbort(t *testing.T) {
	testQueuedInputEngines(t, func(t *testing.T, open func(context.Context, agent.Provider) queuedInputSession) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		modelEntered := make(chan struct{})
		model := &blockingQueuedModel{entered: modelEntered}
		initial := &queuedInputProvider{Provider: model, transform: func(_ context.Context, msg agent.Message) (agent.Message, error) {
			if msg.Content[0].Text != "start" {
				return msg, errors.New("queued input used the model request's provider")
			}
			return msg, nil
		}}
		s := open(ctx, initial)
		prompt := make(chan error, 1)
		go func() { prompt <- s.PromptMessage(ctx, queuedUserMessage("start")) }()
		awaitQueuedInput(t, ctx, modelEntered)
		entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var unblock sync.Once
		defer unblock.Do(func() { close(release) })
		live := &queuedInputProvider{Provider: model, transform: func(ctx context.Context, msg agent.Message) (agent.Message, error) {
			close(entered)
			<-ctx.Done()
			close(canceled)
			<-release
			return msg, nil
		}}
		if _, err := s.SetExecution(live, "", nil); err != nil {
			t.Fatal(err)
		}
		admission := make(chan error, 1)
		go func() { admission <- s.Steer("blocked") }()
		awaitQueuedInput(t, ctx, entered)
		drained, err := s.SetExecution(model, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		s.Abort()
		awaitQueuedInput(t, ctx, canceled)
		if err := awaitQueuedInput(t, ctx, prompt); !errors.Is(err, context.Canceled) {
			t.Fatalf("abort = %v", err)
		}
		select {
		case <-drained:
			t.Fatal("reload retired the input hook before it exited")
		default:
		}
		unblock.Do(func() { close(release) })
		if err := awaitQueuedInput(t, ctx, admission); !errors.Is(err, session.ErrIdle) {
			t.Fatalf("aborted admission = %v", err)
		}
		awaitQueuedInput(t, ctx, drained)
		queue, err := s.Queue(ctx, false)
		if err != nil || len(queue.Steering) > 0 {
			t.Fatalf("queue after abort = %+v, %v", queue, err)
		}
	})
}

type blockingQueuedModel struct {
	entered chan struct{}
}

func (p *blockingQueuedModel) Stream(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	close(p.entered)
	<-ctx.Done()
	return agent.Reply{}, ctx.Err()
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
	entered := make(chan struct{})
	p := &queuedInputProvider{Provider: model, transform: func(ctx context.Context, msg agent.Message) (agent.Message, error) {
		if msg.Content[0].Text == "during close" {
			close(entered)
			<-ctx.Done()
		}
		msg.Content[0].Text += " saved"
		return msg, nil
	}}
	open := func(provider agent.Provider) *durablesession.Session {
		s, err := durablesession.Open(ctx, path, session.Config{Provider: provider, Model: "fixture", Tools: []agent.Tool{tool}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open(p)
	if err := s.Prompt(ctx, "start"); !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("prompt = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(p)
	if err := s.Steer("during park"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("later"); err != nil {
		t.Fatal(err)
	}
	closing := s
	admission := make(chan error, 1)
	go func() { admission <- closing.FollowUp("during close") }()
	awaitQueuedInput(t, ctx, entered)
	closed := make(chan error, 1)
	go func() { closed <- closing.Close() }()
	if err := awaitQueuedInput(t, ctx, closed); err != nil {
		t.Fatal(err)
	}
	if err := awaitQueuedInput(t, ctx, admission); !errors.Is(err, session.ErrIdle) {
		t.Fatalf("admission during close = %v", err)
	}
	var replays atomic.Int32
	s = open(&queuedInputProvider{Provider: model, transform: func(_ context.Context, msg agent.Message) (agent.Message, error) {
		replays.Add(1)
		return msg, errors.New("unexpected input replay")
	}})
	queue, err := s.Queue(ctx, false)
	if err != nil || !slices.Equal(queue.Steering, []string{"during park saved"}) || !slices.Equal(queue.FollowUp, []string{"later saved"}) {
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
	if !slices.Equal(inputs, []string{"start saved", "during park saved", "later saved"}) || replays.Load() != 0 {
		t.Fatalf("recovered inputs = %v, replays = %d", inputs, replays.Load())
	}
}
