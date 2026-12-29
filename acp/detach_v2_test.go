package acp_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

type detachV2Session struct {
	*v2Session
}

func (s *detachV2Session) Running() bool { return true }

type detachV2Backend struct {
	*v2Backend
	admitted atomic.Bool
	detachCh chan bool
}

func (b *detachV2Backend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.v2Backend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	v2, ok := handle.(*v2Session)
	if !ok {
		return nil, errors.New("unexpected session handle type")
	}
	return &detachV2Session{v2Session: v2}, nil
}

func (b *detachV2Backend) DetachRunningSession(ctx context.Context, _ string, _ <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case b.detachCh <- b.admitted.Load():
		return nil
	}
}

func TestACPV2FollowUpErrIdleTakeoverWaitsForAdmissionOnDisconnect(t *testing.T) {
	entered := make(chan struct{})
	allowAdmission := make(chan struct{})
	releasePrompt := make(chan struct{})
	promptDone := make(chan struct{})
	var backend *detachV2Backend
	onPrompt := func(ctx context.Context, s *fakeSession, msg agent.Message) error {
		text := ""
		if len(msg.Content) > 0 {
			text = msg.Content[0].Text
		}
		if text != "takeover" {
			return errors.New("unexpected prompt: " + text)
		}
		close(entered)
		select {
		case <-allowAdmission:
		case <-ctx.Done():
			return ctx.Err()
		}
		backend.admitted.Store(true)
		acp.MarkPromptAdmitted(ctx)
		select {
		case <-releasePrompt:
		case <-ctx.Done():
			return ctx.Err()
		}
		s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "end_turn"})
		close(promptDone)
		return nil
	}
	backend = &detachV2Backend{
		v2Backend: newV2Backend(nil, onPrompt),
		detachCh:  make(chan bool, 1),
	}

	h := startHarness(t, backend)
	initializeV2(t, h, map[string]any{"capabilities": map[string]any{"detachOnDisconnect": true}})
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}})
	newResp := h.readFrame()
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	// The session reports itself busy before its generation is admitted, and
	// FollowUp reports sdk.ErrIdle: queueFollowUpV2 must atomically take over a
	// brand-new turn through deferOrBeginTurn.
	backend.v2Backend.session().setFollowUpErr(sdk.ErrIdle)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "takeover"}}},
	})
	ack, _ := h.readUntilResponse(3)
	if ack["error"] != nil {
		t.Fatalf("takeover prompt: %v", ack["error"])
	}
	if result, ok := ack["result"].(map[string]any); !ok || result["messageId"] == nil {
		t.Fatalf("takeover prompt acknowledgement: %v", ack)
	}

	// The client disconnects immediately after receiving the acknowledgement.
	// Drain the outbound pipe so server writes after the ack observe the closed
	// connection instead of blocking on the test harness.
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for h.outR.Scan() {
		}
	}()
	if err := h.inW.Close(); err != nil {
		t.Fatalf("close client input: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("takeover prompt never entered the session")
	}
	select {
	case admitted := <-backend.detachCh:
		t.Fatalf("session detached before prompt admission (admitted=%v)", admitted)
	case <-time.After(150 * time.Millisecond):
	}

	close(allowAdmission)
	select {
	case admitted := <-backend.detachCh:
		if !admitted {
			t.Fatal("session detached before MarkPromptAdmitted")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("disconnect did not detach after prompt admission")
	}
	close(releasePrompt)
	select {
	case <-promptDone:
	case <-time.After(3 * time.Second):
		t.Fatal("takeover prompt did not finish after detach")
	}
}
