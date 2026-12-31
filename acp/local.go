package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type detachingBackend interface {
	DetachRunningSession(context.Context, string, <-chan struct{}) error
}

func (s *Server) turnContext(ctx context.Context) context.Context {
	if s.ClientCapabilities().DetachOnDisconnect {
		return s.lifetime
	}
	return ctx
}

func (s *Server) steerV2(ctx context.Context, req inboundFrame, ms *managedSession, p PromptParams, msg agent.Message, messageID string) {
	steerer, ok := ms.handle.(interface {
		Steer(context.Context, agent.Message) error
	})
	var (
		err    error
		echoFP [32]byte
		hasFP  bool
	)
	if !ok {
		err = errors.New("session does not accept steering input")
	} else {
		echoFP, hasFP = ms.recordEchoedUserMessage(msg)
		err = steerer.Steer(ctx, msg)
	}
	if err != nil {
		ms.discardEchoedUserFingerprint(echoFP, hasFP)
		code := ErrCodeInternalError
		if errors.Is(err, sdk.ErrIdle) {
			code = ErrCodeInvalidParams
		}
		if err := s.transport.SendError(req.ID, code, err.Error(), nil); err != nil {
			_, _ = fmt.Fprintln(s.stderr, err)
		}
		return
	}
	if err := s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID}); err != nil {
		_, _ = fmt.Fprintln(s.stderr, err)
		return
	}
	s.echoUserPromptV2(p.SessionID, messageID, p.Prompt)
}

// LocalEvent preserves the SDK event fields required by the local terminal,
// including committed entry identifiers and tool previews.
type LocalEvent struct {
	SessionUpdate string          `json:"sessionUpdate"`
	Event         agent.Event     `json:"event"`
	ToolPreview   json.RawMessage `json:"toolPreview,omitempty"`
}

type LocalSnapshot struct {
	CWD        string
	Messages   []agent.Message
	Entries    []transcript.Entry
	Head       string
	Status     sdk.SessionStatus
	Running    bool
	Background []BackgroundItem
}

type localSession interface {
	LocalSnapshot(context.Context, bool) (LocalSnapshot, error)
	Compact(context.Context, int, string) error
}

type LocalTurnFinished struct {
	SessionUpdate string    `json:"sessionUpdate"`
	MessageID     string    `json:"messageId"`
	StopReason    string    `json:"stopReason"`
	Error         *RPCError `json:"error,omitempty"`
}

type LocalSessionParams struct {
	SessionID    string `json:"sessionId"`
	History      bool   `json:"history,omitempty"`
	KeepLast     int    `json:"keepLast,omitempty"`
	Instructions string `json:"instructions,omitempty"`
	Command      string `json:"command,omitempty"`
}

func (s *Server) handleLocal(ctx context.Context, method string, params json.RawMessage) (any, *RPCError) {
	if !s.ClientCapabilities().DuraLocal {
		return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "local terminal capability required"}
	}
	var p LocalSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	local, ok := ms.handle.(localSession)
	if !ok {
		return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "local terminal session controls unavailable"}
	}
	var err error
	switch method {
	case "dura/detach":
		detacher, ok := s.backend.(detachingBackend)
		if !ok {
			return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "detach running session unavailable"}
		}
		err = detacher.DetachRunningSession(ctx, p.SessionID, ms.runningDone())
		if err == nil {
			s.takeSession(p.SessionID)
			return nil, nil
		}
	case "dura/snapshot":
		var snap LocalSnapshot
		snap, err = local.LocalSnapshot(ctx, p.History)
		if err == nil {
			ms.stateMu.Lock()
			snap.Background = ms.backgroundLocked()
			ms.stateMu.Unlock()
			return snap, nil
		}
	case "dura/compact":
		if p.KeepLast < 0 {
			return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "keepLast must be nonnegative"}
		}
		err = local.Compact(ctx, p.KeepLast, p.Instructions)
		if err == nil {
			return nil, nil
		}
	case "dura/command":
		handler, ok := ms.handle.(SlashCommandHandler)
		if ok {
			result, handled, cmdErr := handler.ExecuteSlashCommand(ctx, p.Command)
			err = cmdErr
			if handled && err == nil {
				if result.Snapshot != nil {
					s.sendConfigOptionsV2(p.SessionID, result.Snapshot.ConfigOptions)
				}
				return result.Text, nil
			}
		}
		if err == nil {
			return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "unknown slash command"}
		}
	}
	return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
}

func (s *Server) watchAttachedTurn(id string, done <-chan struct{}) {
	select {
	case <-s.serveDone:
	case <-done:
		if err := s.sendUpdate(id, struct {
			SessionUpdate string `json:"sessionUpdate"`
		}{"dura_attached_idle"}, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			_, _ = fmt.Fprintf(s.stderr, "acp attached turn: %v\n", err)
		}
	}
}

type promptAdmissionKey struct{}

// MarkPromptAdmitted lets a detachable backend confirm the turn is owned by
// the session before EOF removes the accepting connection's attachment.
func MarkPromptAdmitted(ctx context.Context) {
	if ready, ok := ctx.Value(promptAdmissionKey{}).(func()); ok {
		ready()
	}
}

func (ms *managedSession) trackPromptAdmission(ctx context.Context) context.Context {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	return ms.trackPromptAdmissionLocked(ctx)
}

// trackPromptAdmissionLocked installs the admission gate for the active turn.
// Callers must hold ms.turnMu so the gate is in place before any client-visible
// acknowledgement of the turn can be sent.
func (ms *managedSession) trackPromptAdmissionLocked(ctx context.Context) context.Context {
	ready := make(chan struct{})
	ms.admitted = ready
	return context.WithValue(ctx, promptAdmissionKey{}, sync.OnceFunc(func() { close(ready) }))
}

func (ms *managedSession) waitForAdmission() {
	ms.turnMu.Lock()
	ready := ms.admitted
	ms.turnMu.Unlock()
	if ready != nil {
		<-ready
	}
}

func (ms *managedSession) runningDone() <-chan struct{} {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	return ms.turnDone
}
