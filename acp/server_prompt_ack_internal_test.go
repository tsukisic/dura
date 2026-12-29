package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

type ackTestHandle struct{}

func (ackTestHandle) ID() string                { return "sess" }
func (ackTestHandle) CWD() string               { return "/tmp" }
func (ackTestHandle) Snapshot() SessionSnapshot { return SessionSnapshot{} }
func (ackTestHandle) Messages() []agent.Message { return nil }
func (ackTestHandle) SetModel(context.Context, string) (SessionSnapshot, error) {
	return SessionSnapshot{}, nil
}
func (ackTestHandle) SetThinking(context.Context, string) (SessionSnapshot, error) {
	return SessionSnapshot{}, nil
}
func (ackTestHandle) SetMode(context.Context, string) (SessionSnapshot, error) {
	return SessionSnapshot{}, nil
}
func (ackTestHandle) Prompt(context.Context, agent.Message) error { return nil }
func (ackTestHandle) Abort()                                      {}
func (ackTestHandle) Subscribe(func(agent.Event)) func()          { return func() {} }
func (ackTestHandle) Close() error                                { return nil }
func (ackTestHandle) FollowUp(context.Context, agent.Message) error {
	return sdk.ErrIdle
}

type ackBlockingWriter struct {
	once            sync.Once
	responseBlocked chan struct{}
	releaseResponse chan struct{}
	mu              sync.Mutex
	buf             bytes.Buffer
}

func (w *ackBlockingWriter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"result"`)) {
		w.once.Do(func() { close(w.responseBlocked) })
		<-w.releaseResponse
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestQueueFollowUpAckDoesNotHoldTurnMu(t *testing.T) {
	for _, tc := range []struct {
		name          string
		activeTurn    bool
		queued        bool
		cancel        bool
		checkTurnDone bool
	}{
		{name: "deferred_queued_cancel", activeTurn: true, queued: true, cancel: true},
		{name: "new_turn_cancel", activeTurn: false, queued: false, cancel: true, checkTurnDone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &ackBlockingWriter{
				responseBlocked: make(chan struct{}),
				releaseResponse: make(chan struct{}),
			}
			srv := NewServer(nil, strings.NewReader(""), writer, io.Discard)
			ms := &managedSession{handle: ackTestHandle{}}
			if tc.activeTurn {
				_, finish := ms.beginTurnLocked(context.Background())
				defer finish()
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				srv.queueFollowUpV2(context.Background(), inboundFrame{ID: json.RawMessage("1")}, ms,
					PromptParams{SessionID: "sess", Prompt: []ContentBlock{{Type: "text", Text: "queued"}}},
					agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "queued"}}},
					"msg-1")
			}()
			select {
			case <-writer.responseBlocked:
			case <-time.After(3 * time.Second):
				t.Fatal("acknowledgement did not block")
			}

			statusDone := make(chan struct{})
			go func() {
				_ = ms.activeTurn()
				close(statusDone)
			}()
			select {
			case <-statusDone:
			case <-time.After(2 * time.Second):
				t.Fatal("activeTurn blocked on turnMu while acknowledgement was blocked")
			}
			if tc.cancel {
				cancelDone := make(chan struct{})
				go func() {
					ms.cancelActiveTurn()
					close(cancelDone)
				}()
				select {
				case <-cancelDone:
				case <-time.After(2 * time.Second):
					t.Fatal("cancelActiveTurn blocked on turnMu while acknowledgement was blocked")
				}
			}
			if tc.queued {
				ms.turnMu.Lock()
				var ackReady chan struct{}
				if len(ms.deferredPrompts) == 1 {
					ackReady = ms.deferredPrompts[0].ackReady
				}
				ms.turnMu.Unlock()
				if ackReady == nil {
					t.Fatal("deferred prompt missing ackReady before acknowledgement completed")
				}
				select {
				case <-ackReady:
					t.Fatal("ackReady closed before transport acknowledgement was released")
				default:
				}
			}
			close(writer.releaseResponse)
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("queueFollowUpV2 did not finish after acknowledgement unblocked")
			}
			if tc.queued {
				ms.turnMu.Lock()
				var ackReady chan struct{}
				if len(ms.deferredPrompts) == 1 {
					ackReady = ms.deferredPrompts[0].ackReady
				}
				ms.turnMu.Unlock()
				if ackReady == nil {
					t.Fatal("deferred prompt missing ackReady")
				}
				select {
				case <-ackReady:
				case <-time.After(2 * time.Second):
					t.Fatal("ackReady not closed after acknowledgement and echo")
				}
			}
			if tc.checkTurnDone {
				deadline := time.Now().Add(2 * time.Second)
				for ms.activeTurn() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if ms.activeTurn() {
					t.Fatal("canceled new turn did not finish")
				}
			}
		})
	}
}
