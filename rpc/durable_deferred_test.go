package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

const deferredToken = "provider-job-42"

type deferredFixture struct {
	submissions atomic.Int32
	polls       atomic.Int32
	cancels     atomic.Int32
	delay       time.Duration
	poll        func(context.Context) (agent.Reply, error)
}

func (p *deferredFixture) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	p.submissions.Add(1)
	if req.Model != "fixture" {
		return agent.Reply{}, fmt.Errorf("unexpected model %q", req.Model)
	}
	return agent.Reply{StopReason: "deferred", Deferred: &agent.DeferredResponse{Token: deferredToken, PollAfter: p.delay}}, nil
}

func (p *deferredFixture) PollDeferred(ctx context.Context, model, token string, _ func(agent.Block) error) (agent.Reply, error) {
	p.polls.Add(1)
	if model != "fixture" || token != deferredToken {
		return agent.Reply{}, fmt.Errorf("wrong poll route %q, %q", model, token)
	}
	return p.poll(ctx)
}

func (p *deferredFixture) CancelDeferred(_ context.Context, model, token string) error {
	if model != "fixture" || token != deferredToken {
		return fmt.Errorf("wrong cancel route %q, %q", model, token)
	}
	p.cancels.Add(1)
	return nil
}

func deferredConfig(p *deferredFixture) session.Config {
	hooks := extensions.Hooks{Version: "deferred-fixture"}
	wrapped := provider.Retry(hooks.WrapProvider(p), provider.RetryConfig{MaxAttempts: 1})
	return session.Config{Provider: wrapped, Model: "fixture", Controls: session.NewControls(true)}
}

type savedDeferred struct {
	Token      string     `json:"token"`
	PollAt     time.Time  `json:"pollAt"`
	RetryAt    *time.Time `json:"retryAt"`
	RetryCount int        `json:"retryCount"`
}

func closeAtDeferredCheckpoint(t *testing.T, ctx context.Context, path string, p *deferredFixture, kind agent.EventType) savedDeferred {
	t.Helper()
	s, err := durablesession.Open(ctx, path, deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	parked := make(chan struct{}, 1)
	s.Subscribe(func(ev agent.Event) {
		if ev.Type == kind {
			select {
			case parked <- struct{}{}:
			default:
			}
		}
	})
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "start the provider job") }()
	select {
	case <-parked:
	case err := <-done:
		t.Fatalf("prompt ended before checkpoint: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Close returned prompt error %v", err)
	}
	if p.submissions.Load() != 1 || p.cancels.Load() != 0 {
		t.Fatalf("submissions=%d cancels=%d", p.submissions.Load(), p.cancels.Load())
	}

	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	task, err := rt.GetTask(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	var saved savedDeferred
	if err := json.Unmarshal(task.Checkpoint, &saved); err != nil {
		t.Fatal(err)
	}
	if task.Status != durable.Sleeping || saved.Token != deferredToken || saved.PollAt.IsZero() {
		t.Fatalf("checkpoint status=%s value=%+v", task.Status, saved)
	}
	return saved
}

func TestDurableDeferredSDKReopensAtPollDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	first := &deferredFixture{delay: time.Second}
	saved := closeAtDeferredCheckpoint(t, ctx, path, first, agent.EventDeferredPoll)
	if saved.RetryAt != nil || first.polls.Load() != 0 {
		t.Fatalf("unexpected first poll, checkpoint %+v", saved)
	}
	p := &deferredFixture{poll: func(context.Context) (agent.Reply, error) {
		if time.Now().Before(saved.PollAt) {
			return agent.Reply{}, errors.New("polled before checkpoint deadline")
		}
		return recoveryReply("from the original job"), nil
	}}
	s, err := durablesession.Open(ctx, path, deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	assertDeferredResume(t, s.Messages(), s.HasPending(), p)
}

func TestDurableDeferredRPCReopensAtRetryDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	first := &deferredFixture{delay: 10 * time.Millisecond, poll: func(context.Context) (agent.Reply, error) {
		return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "poll overloaded"}
	}}
	saved := closeAtDeferredCheckpoint(t, ctx, path, first, agent.EventAutoRetryStart)
	if saved.RetryAt == nil || !saved.RetryAt.After(saved.PollAt) || saved.RetryCount != 1 || first.polls.Load() != 1 {
		t.Fatalf("retry checkpoint=%+v poll count=%d", saved, first.polls.Load())
	}
	p := &deferredFixture{poll: func(context.Context) (agent.Reply, error) {
		if time.Now().Before(*saved.RetryAt) {
			return agent.Reply{}, errors.New("polled before checkpoint retry deadline")
		}
		return recoveryReply("from the original job"), nil
	}}
	w, err := workspace.Open(ctx, path, "durable", deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var output bytes.Buffer
	if err := rpc.Run(ctx, w, strings.NewReader(`{"id":"resume","type":"resume"}`+"\n"), &output); err != nil {
		t.Fatal(err)
	}
	var lines []rpcRecord
	for line := range strings.Lines(output.String()) {
		var record rpcRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, record)
	}
	settled := recordsOf(lines, "agent_settled")
	ends := recordsOf(lines, "auto_retry_end")
	if lines[0]["success"] != true || len(settled) != 1 || settled[0]["error"] != nil ||
		len(ends) != 1 || ends[0]["success"] != true || ends[0]["attempt"] != float64(1) {
		t.Fatalf("unexpected RPC events %v", recoveryEvents(lines))
	}
	checkRecoveryEvents(t, lines, "response", "agent_start", "agent_end", "auto_retry_start",
		"agent_start", "auto_retry_end", "agent_end", "agent_settled")
	assertDeferredResume(t, w.Messages(), w.HasPending(), p)
}

func assertDeferredResume(t *testing.T, messages []agent.Message, pending bool, p *deferredFixture) {
	t.Helper()
	if p.submissions.Load() != 0 || p.polls.Load() != 1 || p.cancels.Load() != 0 || pending {
		t.Fatalf("submissions=%d polls=%d cancels=%d pending=%v", p.submissions.Load(), p.polls.Load(), p.cancels.Load(), pending)
	}
	if len(messages) != 2 || messages[1].Role != "assistant" || messages[1].Content[0].Text != "from the original job" {
		t.Fatalf("unexpected transcript %+v", messages)
	}
}

func TestDurableDeferredRPCAbortCleansUpAfterReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	first := &deferredFixture{delay: time.Hour}
	closeAtDeferredCheckpoint(t, ctx, path, first, agent.EventDeferredPoll)

	p := &deferredFixture{}
	w, err := workspace.Open(ctx, path, "durable", deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var output bytes.Buffer
	if err := rpc.Run(ctx, w, strings.NewReader(`{"id":"abort","type":"abort"}`+"\n"), &output); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(&output)
	for {
		var record rpcRecord
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["type"] == "response" {
			if record["success"] != true || record["id"] != "abort" {
				t.Fatalf("unexpected abort response %v", record)
			}
			break
		}
	}
	if p.submissions.Load() != 0 || p.polls.Load() != 0 || p.cancels.Load() != 1 || w.HasPending() {
		t.Fatalf("submissions=%d polls=%d cancels=%d pending=%v", p.submissions.Load(), p.polls.Load(), p.cancels.Load(), w.HasPending())
	}
}

func TestDurableDeferredSDKAbortInterruptsInFlightPoll(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := make(chan struct{})
	p := &deferredFixture{delay: time.Millisecond, poll: func(ctx context.Context) (agent.Reply, error) {
		close(started)
		<-ctx.Done()
		return agent.Reply{}, ctx.Err()
	}}
	s, err := durablesession.Open(ctx, filepath.Join(t.TempDir(), "session.sqlite"), deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "start the provider job") }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("prompt ended before polling: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Abort()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("abort returned %v", err)
	}
	if p.polls.Load() != 1 || p.cancels.Load() != 1 || s.HasPending() {
		t.Fatalf("polls=%d cancels=%d pending=%v", p.polls.Load(), p.cancels.Load(), s.HasPending())
	}
}

func TestDurableDeferredSDKCloseDuringPollKeepsToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	started := make(chan struct{})
	first := &deferredFixture{delay: time.Millisecond, poll: func(ctx context.Context) (agent.Reply, error) {
		close(started)
		<-ctx.Done()
		return agent.Reply{}, ctx.Err()
	}}
	s, err := durablesession.Open(ctx, path, deferredConfig(first))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "start the provider job") }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("prompt ended before polling: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Close returned prompt error %v", err)
	}
	if first.cancels.Load() != 0 {
		t.Fatalf("Close canceled provider job %d times", first.cancels.Load())
	}

	next := &deferredFixture{poll: func(context.Context) (agent.Reply, error) {
		return recoveryReply("from the original job"), nil
	}}
	resumed, err := durablesession.Open(ctx, path, deferredConfig(next))
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if err := resumed.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	assertDeferredResume(t, resumed.Messages(), resumed.HasPending(), next)
}

func TestDeferredTokenAlsoWorksInOrdinarySDK(t *testing.T) {
	p := &deferredFixture{delay: time.Millisecond, poll: func(context.Context) (agent.Reply, error) {
		return recoveryReply("from the original job"), nil
	}}
	s, err := session.New(deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(t.Context(), "start the provider job"); err != nil {
		t.Fatal(err)
	}
	if p.submissions.Load() != 1 || p.polls.Load() != 1 || p.cancels.Load() != 0 {
		t.Fatalf("submissions=%d polls=%d cancels=%d", p.submissions.Load(), p.polls.Load(), p.cancels.Load())
	}
}

func TestDurableDeferredAbortRetryCleansUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p := &deferredFixture{delay: time.Millisecond, poll: func(context.Context) (agent.Reply, error) {
		return agent.Reply{}, &provider.APIError{StatusCode: 503, Message: "poll overloaded"}
	}}
	s, err := durablesession.Open(ctx, filepath.Join(t.TempDir(), "session.sqlite"), deferredConfig(p))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Subscribe(func(ev agent.Event) {
		if ev.Type == agent.EventAutoRetryStart {
			s.Controls().AbortRetry()
		}
	})
	if err := s.Prompt(ctx, "start the provider job"); err == nil || errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "Retry cancelled") {
		t.Fatalf("abort_retry returned %v", err)
	}
	if p.submissions.Load() != 1 || p.polls.Load() != 1 || p.cancels.Load() != 1 || s.HasPending() {
		t.Fatalf("submissions=%d polls=%d cancels=%d pending=%v", p.submissions.Load(), p.polls.Load(), p.cancels.Load(), s.HasPending())
	}
}
