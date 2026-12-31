package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

func (s *fakeSession) subscriberCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

type sharedSessionBackend struct {
	*v2Backend
	mu     sync.Mutex
	shared *v2Session
}

func newSharedSessionBackend(onPrompt func(context.Context, *fakeSession, agent.Message) error) *sharedSessionBackend {
	return &sharedSessionBackend{v2Backend: newV2Backend(nil, onPrompt)}
}

func (b *sharedSessionBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.v2Backend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	v2 := handle.(*v2Session)
	b.mu.Lock()
	b.shared = v2
	b.mu.Unlock()
	return v2, nil
}

func (b *sharedSessionBackend) OpenSession(_ context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.shared == nil || b.shared.ID() != req.SessionID {
		return nil, acp.ErrSessionNotFound
	}
	return b.shared, nil
}

func TestACPV2ObserverStreamsLiveUpdatesWithoutDriverDuplicates(t *testing.T) {
	t.Parallel()
	planPreview, err := json.Marshal(sdk.ToolPreview{
		Name: "update_plan",
		Plan: &sdk.PlanPreview{
			Entries: []sdk.PlanEntry{
				{Content: "Inspect code", Priority: "high", Status: "completed"},
				{Content: "Ship observer", Priority: "high", Status: "in_progress"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var turnSeq atomic.Int32
	backend := newSharedSessionBackend(func(_ context.Context, s *fakeSession, msg agent.Message) error {
		n := turnSeq.Add(1)
		text := msg.Content[0].Text
		s.emit(agent.Event{Type: agent.EventAgentStart})
		s.emit(agent.Event{Type: agent.EventMessageStart, Message: &msg})
		s.emit(agent.Event{Type: agent.EventMessageEnd, EntryID: "entry-user-" + text, Message: &msg})
		s.emit(agent.Event{Type: agent.EventMessageStart})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "thinking", Text: "plan:" + text}})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "alpha-" + text + " "}})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "beta"}})
		callID := "call-read-" + text
		planID := "call-plan-" + text
		s.emit(agent.Event{
			Type: agent.EventMessageEnd,
			Message: &agent.Message{
				Role: "assistant",
				Content: []agent.Block{
					{Type: "text", Text: "alpha-" + text + " beta"},
					{Type: "tool_call", ID: callID, Name: "read", Arguments: json.RawMessage(`{"path":"notes.txt"}`)},
					{Type: "tool_call", ID: planID, Name: "update_plan", Arguments: json.RawMessage(`{"entries":[]}`)},
				},
			},
		})
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: callID, ToolName: "read"})
		s.emit(agent.Event{Type: agent.EventToolExecutionDelta, ToolCallID: callID, ToolName: "read", Output: "chunk-1"})
		s.emit(agent.Event{
			Type: agent.EventToolExecutionEnd, ToolCallID: callID, ToolName: "read",
			Message: &agent.Message{Role: "tool", Content: []agent.Block{{Type: "text", Text: "chunk-1-done"}}},
		})
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: planID, ToolName: "update_plan"})
		s.emit(agent.Event{
			Type: agent.EventToolExecutionEnd, ToolCallID: planID, ToolName: "update_plan",
			ToolPreview: planPreview,
			Message:     &agent.Message{Role: "tool", Content: []agent.Block{{Type: "text", Text: "plan updated"}}},
		})
		s.emit(agent.Event{
			Type:       agent.EventTurnEnd,
			StopReason: "stop",
			Usage:      &agent.Usage{Input: int64(10 * n), Output: int64(5 * n)},
		})
		s.emit(agent.Event{Type: agent.EventAgentEnd})
		return nil
	})

	cwd := t.TempDir()
	driver := startHarness(t, backend)
	observer := startHarness(t, backend)
	initializeV2(t, driver, nil)
	initializeV2(t, observer, nil)

	driver.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": cwd, "mcpServers": []any{}}})
	newResp := driver.readFrame()
	if newResp["error"] != nil {
		t.Fatalf("driver session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	observer.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/resume", "params": map[string]any{"sessionId": sessionID, "cwd": cwd}})
	resResp := observer.readFrame()
	if resResp["error"] != nil {
		t.Fatalf("observer session/resume: %v", resResp["error"])
	}

	// Run two consecutive turns on driver to verify both live streaming and clean
	// observer turnStreamer reset across turn boundaries.
	for i, promptText := range []string{"t1", "t2"} {
		reqID := 10 + i
		driver.send(map[string]any{
			"jsonrpc": "2.0", "id": reqID, "method": "session/prompt",
			"params": map[string]any{
				"sessionId": sessionID,
				"prompt":    []any{map[string]any{"type": "text", "text": promptText}},
			},
		})
		ack, pre := driver.readUntilResponse(reqID)
		if ack["error"] != nil {
			t.Fatalf("driver prompt %s: %v", promptText, ack["error"])
		}
		if len(pre) != 0 {
			t.Fatalf("unexpected frames before prompt ack: %v", pre)
		}

		type turnResult struct {
			texts        []string
			thoughts     []string
			users        []string
			toolUpdates  []map[string]any
			plans        int
			usageUpdates int
			running      int
			idles        []map[string]any
		}
		collectTurn := func(h *rpcHarness) turnResult {
			var r turnResult
			for len(r.idles) == 0 {
				frame := h.readFrame()
				kind, update := h.update(frame)
				assertNoKnife(t, update)
				switch kind {
				case "user_message_chunk":
					if content, ok := update["content"].(map[string]any); ok {
						if txt, _ := content["text"].(string); txt != "" {
							r.users = append(r.users, txt)
						}
					}
				case "agent_message_chunk":
					if content, ok := update["content"].(map[string]any); ok {
						if txt, _ := content["text"].(string); txt != "" {
							r.texts = append(r.texts, txt)
						}
					}
				case "agent_thought_chunk":
					if content, ok := update["content"].(map[string]any); ok {
						if txt, _ := content["text"].(string); txt != "" {
							r.thoughts = append(r.thoughts, txt)
						}
					}
				case "tool_call_update":
					r.toolUpdates = append(r.toolUpdates, update)
				case "plan_update":
					r.plans++
				case "usage_update":
					r.usageUpdates++
				case "state_update":
					switch update["state"] {
					case "running":
						r.running++
					case "idle":
						r.idles = append(r.idles, update)
					}
				}
			}
			return r
		}

		// Read driver and observer concurrently because startHarness uses an
		// unbuffered io.Pipe() that blocks writes until the peer reads.
		dCh := make(chan turnResult, 1)
		oCh := make(chan turnResult, 1)
		go func() { dCh <- collectTurn(driver) }()
		go func() { oCh <- collectTurn(observer) }()
		dRes := <-dCh
		oRes := <-oCh
		if dRes.running != 1 {
			t.Fatalf("turn %s driver running count = %d, want 1", promptText, dRes.running)
		}

		wantText := "alpha-" + promptText + " beta"
		if strings.Join(dRes.texts, "") != wantText {
			t.Fatalf("turn %s driver text = %q (chunks=%v), want %q (zero duplicates)", promptText, strings.Join(dRes.texts, ""), dRes.texts, wantText)
		}
		if strings.Join(oRes.texts, "") != wantText {
			t.Fatalf("turn %s observer text = %q (chunks=%v), want %q", promptText, strings.Join(oRes.texts, ""), oRes.texts, wantText)
		}
		if len(dRes.thoughts) != 1 || dRes.thoughts[0] != "plan:"+promptText {
			t.Fatalf("turn %s driver thoughts = %v, want 1", promptText, dRes.thoughts)
		}
		if len(oRes.thoughts) != 1 || oRes.thoughts[0] != "plan:"+promptText {
			t.Fatalf("turn %s observer thoughts = %v, want 1", promptText, oRes.thoughts)
		}
		if len(dRes.users) != 1 || dRes.users[0] != promptText {
			t.Fatalf("turn %s driver user chunks = %v, want [%s]", promptText, dRes.users, promptText)
		}
		if len(oRes.users) != 1 || oRes.users[0] != promptText {
			t.Fatalf("turn %s observer user chunks = %v, want [%s]", promptText, oRes.users, promptText)
		}
		if dRes.plans != 1 || oRes.plans != 1 {
			t.Fatalf("turn %s plans driver=%d observer=%d, want 1/1", promptText, dRes.plans, oRes.plans)
		}
		if dRes.usageUpdates != 1 || oRes.usageUpdates != 1 {
			t.Fatalf("turn %s usage_update driver=%d observer=%d, want 1/1", promptText, dRes.usageUpdates, oRes.usageUpdates)
		}
		if len(dRes.toolUpdates) != len(oRes.toolUpdates) || len(oRes.toolUpdates) < 4 {
			t.Fatalf("turn %s tool_call_update counts driver=%d observer=%d", promptText, len(dRes.toolUpdates), len(oRes.toolUpdates))
		}
		if oRes.running != 1 {
			t.Fatalf("turn %s observer running count = %d, want 1", promptText, oRes.running)
		}
		if len(dRes.idles) != 1 || dRes.idles[0]["stopReason"] != "end_turn" {
			t.Fatalf("turn %s driver idle = %v", promptText, dRes.idles)
		}
		if len(oRes.idles) != 1 || oRes.idles[0]["stopReason"] != "end_turn" {
			t.Fatalf("turn %s observer idle = %v", promptText, oRes.idles)
		}
		wantInput := float64(10 * (i + 1))
		if u, ok := oRes.idles[0]["usage"].(map[string]any); !ok || u["inputTokens"] != wantInput {
			t.Fatalf("turn %s observer idle usage = %v, want inputTokens=%v", promptText, oRes.idles[0]["usage"], wantInput)
		}
	}
}

func TestACPV1ObserverStreamsLiveUpdatesWithoutDriverDuplicates(t *testing.T) {
	t.Parallel()
	planPreview, err := json.Marshal(sdk.ToolPreview{
		Name: "update_plan",
		Plan: &sdk.PlanPreview{
			Entries: []sdk.PlanEntry{{Content: "Step 1", Priority: "medium", Status: "in_progress"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	backend := newSharedSessionBackend(func(_ context.Context, s *fakeSession, _ agent.Message) error {
		s.emit(agent.Event{Type: agent.EventAgentStart})
		s.emit(agent.Event{Type: agent.EventMessageStart})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "v1-reply"}})
		s.emit(agent.Event{
			Type: agent.EventMessageEnd,
			Message: &agent.Message{
				Role: "assistant",
				Content: []agent.Block{
					{Type: "text", Text: "v1-reply"},
					{Type: "tool_call", ID: "tc-1", Name: "update_plan", Arguments: json.RawMessage(`{"entries":[]}`)},
				},
			},
		})
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-1", ToolName: "update_plan"})
		s.emit(agent.Event{
			Type: agent.EventToolExecutionEnd, ToolCallID: "tc-1", ToolName: "update_plan",
			ToolPreview: planPreview,
			Message:     &agent.Message{Role: "tool", Content: []agent.Block{{Type: "text", Text: "ok"}}},
		})
		s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop"})
		s.emit(agent.Event{Type: agent.EventAgentEnd})
		return nil
	})

	cwd := t.TempDir()
	driver := startHarness(t, backend)
	observer := startHarness(t, backend)
	for _, h := range []*rpcHarness{driver, observer} {
		h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
		if resp := h.readFrame(); resp["error"] != nil {
			t.Fatalf("initialize v1: %v", resp["error"])
		}
	}

	driver.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": cwd, "mcpServers": []any{}}})
	newResp := driver.readFrame()
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	observer.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/resume", "params": map[string]any{"sessionId": sessionID, "cwd": cwd}})
	if resResp := observer.readFrame(); resResp["error"] != nil {
		t.Fatalf("observer v1 resume: %v", resResp["error"])
	}

	// Read observer concurrently so its unbuffered io.Pipe never back-pressures
	// driver's synchronous emit().
	type v1ObsResult struct {
		text       string
		toolCall   int
		toolUpdate int
		plan       int
		state      int
	}
	obsCh := make(chan v1ObsResult, 1)
	go func() {
		var r v1ObsResult
		for r.plan == 0 {
			frame := observer.readFrame()
			kind, update := observer.update(frame)
			switch kind {
			case "agent_message_chunk":
				r.text += update["content"].(map[string]any)["text"].(string)
			case "tool_call":
				r.toolCall++
			case "tool_call_update":
				r.toolUpdate++
			case "plan":
				r.plan++
			case "state_update":
				r.state++
			}
		}
		obsCh <- r
	}()

	driver.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	resp, driverNotifs := driver.readUntilResponse(3)
	if resp["error"] != nil {
		t.Fatalf("driver v1 prompt: %v", resp["error"])
	}

	var driverTexts, driverToolOpens, driverPlans int
	for _, frame := range driverNotifs {
		kind, _ := driver.update(frame)
		switch kind {
		case "agent_message_chunk":
			driverTexts++
		case "tool_call":
			driverToolOpens++
		case "plan":
			driverPlans++
		}
	}
	if driverTexts != 1 || driverToolOpens != 1 || driverPlans != 1 {
		t.Fatalf("driver v1 counts text=%d tool_call=%d plan=%d, want 1/1/1", driverTexts, driverToolOpens, driverPlans)
	}

	obs := <-obsCh
	if obs.text != "v1-reply" || obs.toolCall != 1 || obs.toolUpdate != 1 || obs.plan != 1 || obs.state != 0 {
		t.Fatalf("observer v1 text=%q tool_call=%d tool_call_update=%d plan=%d state_update=%d",
			obs.text, obs.toolCall, obs.toolUpdate, obs.plan, obs.state)
	}
}

type localDetachSession struct {
	*v2Session
	turnDone chan struct{}
}

func (s *localDetachSession) TurnDone() <-chan struct{} { return s.turnDone }

type localDetachBackend struct {
	*v2Backend
	mu   sync.Mutex
	sess *localDetachSession
}

func (b *localDetachBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.v2Backend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	s := &localDetachSession{v2Session: handle.(*v2Session), turnDone: make(chan struct{})}
	b.mu.Lock()
	b.sess = s
	b.mu.Unlock()
	return s, nil
}

func (b *localDetachBackend) DetachRunningSession(context.Context, string, <-chan struct{}) error {
	return nil
}

func TestACPDuraLocalObserverRetainsDuraEventAndAttachedIdle(t *testing.T) {
	t.Parallel()
	backend := &localDetachBackend{v2Backend: newV2Backend(nil, nil)}
	h := startHarness(t, backend)
	res := initializeV2(t, h, map[string]any{"capabilities": map[string]any{"duraLocal": true}})
	if res["duraLocal"] != true {
		t.Fatalf("expected duraLocal=true in initialize result, got %v", res)
	}

	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}})
	if newResp := h.readFrame(); newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}

	backend.mu.Lock()
	sess := backend.sess
	backend.mu.Unlock()

	preview := json.RawMessage(`{"name":"update_plan"}`)
	go func() {
		sess.emit(agent.Event{Type: agent.EventAgentStart})
		sess.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "local-chunk"}})
		sess.emit(agent.Event{Type: agent.EventToolExecutionEnd, ToolCallID: "tc1", ToolName: "update_plan", ToolPreview: preview})
		sess.emit(agent.Event{Type: agent.EventAgentEnd})
		close(sess.turnDone)
	}()

	var duraEvents int
	var sawAttachedIdle bool
	for !sawAttachedIdle {
		frame := h.readFrame()
		kind, update := h.update(frame)
		switch kind {
		case "dura_event":
			duraEvents++
		case "dura_attached_idle":
			sawAttachedIdle = true
		case "agent_message_chunk", "state_update", "tool_call_update":
			t.Fatalf("DuraLocal observer must not emit duplicate standard update %q: %v", kind, update)
		}
	}
	if duraEvents != 4 {
		t.Fatalf("dura_event count = %d, want 4", duraEvents)
	}
}

func TestACPObserverCleanupUnsubscribesOnCloseAndDisconnect(t *testing.T) {
	t.Parallel()
	backend := newSharedSessionBackend(nil)
	cwd := t.TempDir()

	driver := startHarness(t, backend)
	observer1 := startHarness(t, backend)
	observer2 := startHarness(t, backend)
	initializeV2(t, driver, nil)
	initializeV2(t, observer1, nil)
	initializeV2(t, observer2, nil)

	driver.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": cwd, "mcpServers": []any{}}})
	sessionID := driver.readFrame()["result"].(map[string]any)["sessionId"].(string)

	observer1.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/resume", "params": map[string]any{"sessionId": sessionID, "cwd": cwd}})
	if resp := observer1.readFrame(); resp["error"] != nil {
		t.Fatalf("observer1 resume: %v", resp["error"])
	}
	observer2.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/resume", "params": map[string]any{"sessionId": sessionID, "cwd": cwd}})
	if resp := observer2.readFrame(); resp["error"] != nil {
		t.Fatalf("observer2 resume: %v", resp["error"])
	}

	sess := backend.shared.fakeSession
	// Each v2 connection installs 2 subscriptions: subagent watch + observer.
	if got := sess.subscriberCount(); got != 6 {
		t.Fatalf("subscriber count with 3 v2 conns = %d, want 6", got)
	}

	// observer1 closes explicitly via session/close.
	observer1.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	if resp := observer1.readFrame(); resp["error"] != nil {
		t.Fatalf("observer1 close: %v", resp["error"])
	}
	if got := sess.subscriberCount(); got != 4 {
		t.Fatalf("subscriber count after observer1 close = %d, want 4", got)
	}

	// observer2 disconnects abruptly (EOF). Wait for its subscriber count to
	// drop without consuming observer2.done (which startHarness's t.Cleanup reads).
	if err := observer2.inW.Close(); err != nil {
		t.Fatalf("close observer2 pipe: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for sess.subscriberCount() != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("subscriber count after observer2 disconnect = %d, want 2", sess.subscriberCount())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Emitting events after observers detached must not panic or block. Emit in a
	// goroutine because driver's unbuffered io.Pipe blocks writes until read.
	go func() {
		sess.emit(agent.Event{Type: agent.EventAgentStart})
		sess.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "after-detach"}})
		sess.emit(agent.Event{Type: agent.EventAgentEnd})
	}()

	var sawIdle bool
	for !sawIdle {
		kind, update := driver.update(driver.readFrame())
		if kind == "state_update" && update["state"] == "idle" {
			sawIdle = true
		}
	}
}

type peerTurnDoneSession struct {
	*v2Session
	running    atomic.Bool
	turnDone   chan struct{}
	onFollowUp func(agent.Message) error
}

func (s *peerTurnDoneSession) Running() bool             { return s.running.Load() }
func (s *peerTurnDoneSession) TurnDone() <-chan struct{} { return s.turnDone }
func (s *peerTurnDoneSession) FollowUp(ctx context.Context, msg agent.Message) error {
	if s.onFollowUp != nil {
		return s.onFollowUp(msg)
	}
	return s.v2Session.FollowUp(ctx, msg)
}

type peerTurnDoneBackend struct {
	*v2Backend
	sess *peerTurnDoneSession
}

func (b *peerTurnDoneBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.v2Backend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	s := &peerTurnDoneSession{v2Session: handle.(*v2Session), turnDone: make(chan struct{})}
	s.running.Store(true)
	b.sess = s
	return s, nil
}

func TestACPV2FollowUpErrIdleWaitsForPeerTurnDone(t *testing.T) {
	t.Parallel()
	promptEntered := make(chan string, 1)
	var backend *peerTurnDoneBackend
	backend = &peerTurnDoneBackend{
		v2Backend: newV2Backend(nil, func(_ context.Context, s *fakeSession, msg agent.Message) error {
			if backend.sess.running.Load() {
				return errors.New("prompt entered before peer turn finished")
			}
			promptEntered <- msg.Content[0].Text
			s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "took-over"}})
			s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop"})
			return nil
		}),
	}

	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	// Peer is exiting its turn: Running() is still true, FollowUp returns sdk.ErrIdle.
	backend.sess.setFollowUpErr(sdk.ErrIdle)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "peer-followup"}},
		},
	})
	ack, _ := h.readUntilResponse(3)
	if ack["error"] != nil {
		t.Fatalf("peer prompt ack error: %v", ack["error"])
	}

	select {
	case got := <-promptEntered:
		t.Fatalf("prompt ran before peerTurnDone closed: %q", got)
	case <-time.After(80 * time.Millisecond):
	}

	// Peer finishes cleanup and closes TurnDone. Drain frames concurrently so
	// user_message_chunk / state_update(running) writes on the unbuffered pipe
	// never block runPromptV2 before handle.Prompt executes.
	readDone := make(chan string, 1)
	go func() {
		var gotText string
		for {
			kind, update := h.update(h.readFrame())
			switch kind {
			case "agent_message_chunk":
				gotText += update["content"].(map[string]any)["text"].(string)
			case "state_update":
				if update["state"] == "idle" {
					if update["error"] != nil {
						t.Errorf("unexpected idle error: %v", update["error"])
					}
					readDone <- gotText
					return
				}
			}
		}
	}()

	backend.sess.running.Store(false)
	close(backend.sess.turnDone)

	select {
	case got := <-promptEntered:
		if got != "peer-followup" {
			t.Fatalf("prompt text = %q, want peer-followup", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("takeover prompt did not start after peerTurnDone closed")
	}

	gotText := <-readDone
	if gotText != "took-over" {
		t.Fatalf("gotText = %q, want took-over", gotText)
	}
}

func TestACPV2PromptEntryRaceFallsBackToFollowUpAndHandsOffToObserver(t *testing.T) {
	t.Parallel()
	followUpSeen := make(chan string, 1)
	var backend *peerTurnDoneBackend
	backend = &peerTurnDoneBackend{
		v2Backend: newV2Backend(nil, func(_ context.Context, _ *fakeSession, _ agent.Message) error {
			// Simulate entry race: Running() was false during acceptPromptV2,
			// then another peer won Prompt() before this goroutine entered.
			backend.sess.running.Store(true)
			return acp.ErrNotActiveDriver
		}),
	}

	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	// Start with Running() == false so acceptPromptV2 takes the direct Prompt path.
	backend.sess.running.Store(false)
	backend.sess.onFollowUp = func(msg agent.Message) error {
		followUpSeen <- msg.Content[0].Text
		return nil
	}

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "raced-prompt"}},
		},
	})
	ack, pre := h.readUntilResponse(3)
	if ack["error"] != nil {
		t.Fatalf("prompt ack error: %v", ack["error"])
	}

	// Drain frames concurrently so unbuffered pipe writes never block runPromptV2.
	type observedResult struct {
		userTexts []string
		agentText string
		stop      string
		errObj    any
	}
	done := make(chan observedResult, 1)
	go func() {
		var res observedResult
		handle := func(frame map[string]any) bool {
			kind, update := h.update(frame)
			switch kind {
			case "user_message_chunk":
				if c, ok := update["content"].(map[string]any); ok {
					if txt, _ := c["text"].(string); txt != "" {
						res.userTexts = append(res.userTexts, txt)
					}
				}
			case "agent_message_chunk":
				if c, ok := update["content"].(map[string]any); ok {
					if txt, _ := c["text"].(string); txt != "" {
						res.agentText += txt
					}
				}
			case "state_update":
				if update["state"] == "idle" {
					res.stop, _ = update["stopReason"].(string)
					res.errObj = update["error"]
					return true
				}
			}
			return false
		}
		for _, frame := range pre {
			if handle(frame) {
				done <- res
				return
			}
		}
		for {
			if handle(h.readFrame()) {
				done <- res
				return
			}
		}
	}()

	select {
	case got := <-followUpSeen:
		if got != "raced-prompt" {
			t.Fatalf("fallback follow-up text = %q, want raced-prompt", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("entry race did not fall back to FollowUp")
	}

	// Give runPromptV2 a brief beat to hand off to observer mode, then simulate
	// peer finishing the combined turn (including re-broadcasting our user msg).
	time.Sleep(30 * time.Millisecond)
	backend.sess.emit(agent.Event{
		Type:    agent.EventMessageEnd,
		EntryID: "ent-raced",
		Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "raced-prompt"}}},
	})
	backend.sess.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "peer-answered"}})
	backend.sess.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop"})
	backend.sess.running.Store(false)
	backend.sess.emit(agent.Event{Type: agent.EventAgentEnd, StopReason: "stop"})

	select {
	case res := <-done:
		if res.errObj != nil || res.stop != "end_turn" {
			t.Fatalf("observer idle = (stop=%q, err=%v), want (end_turn, nil)", res.stop, res.errObj)
		}
		if res.agentText != "peer-answered" {
			t.Fatalf("observer agentText = %q, want peer-answered", res.agentText)
		}
		if len(res.userTexts) != 1 || res.userTexts[0] != "raced-prompt" {
			t.Fatalf("observer userTexts = %v, want exact single [raced-prompt] (no duplicate)", res.userTexts)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for handed-off observer idle")
	}
}

func TestACPV2ResumeTurnNonDriverPreservesObserverStream(t *testing.T) {
	t.Parallel()
	backend := &peerTurnDoneBackend{
		v2Backend: newV2Backend(nil, nil),
	}
	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir(), "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	// Peer is actively driving and already streamed a chunk to this observer.
	backend.sess.running.Store(true)
	go func() {
		backend.sess.emit(agent.Event{Type: agent.EventAgentStart})
		backend.sess.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "before-"}})
	}()
	for {
		kind, update := h.update(h.readFrame())
		if kind == "agent_message_chunk" && update["content"].(map[string]any)["text"] == "before-" {
			break
		}
	}

	// Non-driver invokes session/resume_turn -> must fail cleanly WITHOUT
	// emitting state_update("idle", "error") or resetting observer streaming.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/resume_turn", "params": map[string]any{"sessionId": sessionID}})
	resp, pre := h.readUntilResponse(3)
	if resp["error"] == nil {
		t.Fatalf("expected non-driver session/resume_turn error, got %v", resp)
	}
	for _, f := range pre {
		if kind, upd := h.update(f); kind == "state_update" && upd["state"] == "idle" {
			t.Fatalf("non-driver resume_turn polluted observer with idle state_update: %v", f)
		}
	}

	// Peer continues streaming and finishes normally.
	go func() {
		backend.sess.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "after"}})
		backend.sess.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop"})
		backend.sess.running.Store(false)
		backend.sess.emit(agent.Event{Type: agent.EventAgentEnd, StopReason: "stop"})
	}()

	var sawAfter, sawIdle bool
	for !sawIdle {
		kind, upd := h.update(h.readFrame())
		switch kind {
		case "agent_message_chunk":
			if upd["content"].(map[string]any)["text"] == "after" {
				sawAfter = true
			}
		case "state_update":
			if upd["state"] == "idle" {
				if upd["error"] != nil || upd["stopReason"] != "end_turn" {
					t.Fatalf("unexpected observer idle after peer finish: %v", upd)
				}
				sawIdle = true
			}
		}
	}
	if !sawAfter {
		t.Fatal("observer missed peer stream chunk after rejected resume_turn")
	}
}
