package acp

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

type managedSession struct {
	handle SessionHandle

	// drivingTurn is true strictly while this connection owns a foreground turn
	// (ACP v1 handlePrompt, handleResumeTurn, or ACP v2 runPromptV2). While true,
	// the persistent observer subscription skips standard session/update emission
	// so the active foreground turnStreamer never double-emits frames.
	drivingTurn atomic.Bool

	turnMu           sync.Mutex
	turnActive       bool
	turnCancel       context.CancelFunc
	turnDone         chan struct{}
	admitted         <-chan struct{}
	turnFinishLocked func()
	deferredPrompts  []queuedPromptV2
	// streamer is the turn currently streaming updates for this session; it is
	// the only place that knows which tool calls the client already saw.
	streamer *turnStreamer

	// observerMu serialises read-only live observation of turns driven by other
	// connections or background workers, including lazy turnStreamer lifecycle.
	observerMu       sync.Mutex
	observerOff      func()
	observerStreamer *turnStreamer
	observerRunning  bool

	// echoMu tracks user messages already pre-echoed on this connection via
	// echoUserPromptV2 so live EventMessageEnd{Role:"user"} broadcasts skip
	// echoing this connection's own prompts twice while still surfacing user
	// prompts queued from peer connections.
	echoMu         sync.Mutex
	echoedUserMsgs [][32]byte

	// stateMu serialises the ACP v2 foreground state machine, the live subagent
	// set, and the state_update / subagent_update frames both produce. Holding it
	// across the frame writes keeps one ordering guarantee: a subagent is
	// announced by subagent_update before any state_update.background names it.
	stateMu             sync.Mutex
	foreground          string
	stopReason          string
	usage               *Usage
	stateErr            *RPCError
	requiresActionCount int
	subagents           map[string]subagentBackground
	subagentOff         func()
	processOff          func()
}

// queuedPromptV2 is a prompt accepted while the turn slot was active outside a
// durable generation window (e.g. pipelined prompts or slash commands).
type queuedPromptV2 struct {
	params       PromptParams
	msg          agent.Message
	messageID    string
	echoRecorded bool
	echoFP       [32]byte
	hasEchoFP    bool
	// ackReady closes after the acknowledgement and echo for a deferred prompt
	// are written. runPromptV2 waits on it before consuming the prompt so the
	// wire ordering (ack before consumption) is preserved without holding turnMu
	// across blocking transport writes.
	ackReady chan struct{}
}

func userMessageFingerprint(msg agent.Message) ([32]byte, bool) {
	var blocks []ContentBlock
	for _, b := range msg.Content {
		if cb, ok := agentBlockToContentBlock(b); ok {
			blocks = append(blocks, cb)
		}
	}
	if len(blocks) == 0 {
		return [32]byte{}, false
	}
	raw, err := json.Marshal(blocks)
	if err != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(raw), true
}

func (ms *managedSession) recordEchoedUserMessage(msg agent.Message) ([32]byte, bool) {
	fp, ok := userMessageFingerprint(msg)
	if !ok {
		return [32]byte{}, false
	}
	ms.echoMu.Lock()
	ms.echoedUserMsgs = append(ms.echoedUserMsgs, fp)
	ms.echoMu.Unlock()
	return fp, true
}

func (ms *managedSession) consumeEchoedUserMessage(msg agent.Message) bool {
	fp, ok := userMessageFingerprint(msg)
	if !ok {
		return false
	}
	ms.echoMu.Lock()
	defer ms.echoMu.Unlock()
	idx := slices.Index(ms.echoedUserMsgs, fp)
	if idx < 0 {
		return false
	}
	ms.echoedUserMsgs = slices.Delete(ms.echoedUserMsgs, idx, idx+1)
	return true
}

func (ms *managedSession) discardEchoedUserFingerprint(fp [32]byte, ok bool) {
	if !ok {
		return
	}
	ms.echoMu.Lock()
	defer ms.echoMu.Unlock()
	if idx := slices.Index(ms.echoedUserMsgs, fp); idx >= 0 {
		ms.echoedUserMsgs = slices.Delete(ms.echoedUserMsgs, idx, idx+1)
	}
}

// subagentBackground is one subagent still running behind the foreground.
type subagentBackground struct {
	title string
	cwd   string
}

func (m *managedSession) setStreamer(ts *turnStreamer) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	m.streamer = ts
}

func (m *managedSession) activeStreamer() *turnStreamer {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	return m.streamer
}

func (m *managedSession) cancelActiveTurn() <-chan struct{} {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if !m.turnActive {
		return nil
	}
	if m.turnCancel != nil {
		m.turnCancel()
	}
	m.handle.Abort()
	return m.turnDone
}

func (s *Server) handlePrompt(ctx context.Context, params json.RawMessage) (PromptResult, *RPCError) {
	var p PromptParams
	if err := json.Unmarshal(params, &p); err != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/prompt params: " + err.Error()}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return PromptResult{}, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	msg, err := contentBlocksToAgentMessage(p.Prompt)
	if err != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}

	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		return PromptResult{}, rpcErr
	}
	defer finishTurn()

	ms.drivingTurn.Store(true)
	defer ms.drivingTurn.Store(false)
	ms.resetObserverStreamer()

	// Subscribe before any work so slash commands that drive durable work (such
	// as /compact) can stream their progress updates to the client.
	snapshot := ms.handle.Snapshot()
	streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	ms.setStreamer(streamer)
	defer ms.setStreamer(nil)
	unsubscribe := ms.handle.Subscribe(streamer.onEvent)
	defer unsubscribe()

	if slashHandler, ok := ms.handle.(SlashCommandHandler); ok && len(p.Prompt) == 1 && p.Prompt[0].Type == "text" {
		if trimmed := strings.TrimSpace(p.Prompt[0].Text); strings.HasPrefix(trimmed, "/") {
			res, handled, cmdErr := slashHandler.ExecuteSlashCommand(turnCtx, trimmed)
			if handled {
				if turnCtx.Err() != nil || errors.Is(cmdErr, context.Canceled) {
					return PromptResult{StopReason: "cancelled"}, nil
				}
				if cmdErr != nil {
					return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: cmdErr.Error()}
				}
				if res.Text != "" {
					_ = s.sendUpdate(p.SessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     newShortID(),
						Content:       ContentBlock{Type: "text", Text: res.Text},
					}, nil)
				}
				if res.Snapshot != nil {
					if res.Snapshot.Modes != nil && res.Snapshot.Modes.CurrentModeID != "" {
						_ = s.sendUpdate(p.SessionID, CurrentModeUpdateNotification{
							SessionUpdate: "current_mode_update",
							CurrentModeID: res.Snapshot.Modes.CurrentModeID,
						}, nil)
					}
					if len(res.Snapshot.ConfigOptions) > 0 {
						_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
							SessionUpdate: "config_option_update",
							ConfigOptions: res.Snapshot.ConfigOptions,
						}, nil)
					}
				}
				return PromptResult{StopReason: "end_turn"}, nil
			}
		}
	}

	promptErr := ms.handle.Prompt(turnCtx, msg)

	cancelled := turnCtx.Err() != nil || errors.Is(promptErr, context.Canceled) || streamer.wasAborted()
	if cancelled {
		return PromptResult{
			StopReason: "cancelled",
			Usage:      streamer.usage(),
		}, nil
	}
	if errors.Is(promptErr, sdk.ErrSessionParked) {
		// The turn parked on a durable checkpoint; it resumes explicitly.
		return PromptResult{StopReason: "parked", Usage: streamer.usage()}, nil
	}
	if promptErr != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: promptErr.Error()}
	}
	return PromptResult{
		StopReason: streamer.stopReason(),
		Usage:      streamer.usage(),
	}, nil
}

func (s *Server) sessionResumer(sessionID string) (*managedSession, TaskResumer, *RPCError) {
	ms := s.getSession(sessionID)
	if ms == nil {
		return nil, nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	resumer, ok := ms.handle.(TaskResumer)
	if !ok {
		return nil, nil, &RPCError{Code: ErrCodeInvalidRequest, Message: "session does not support durable task controls"}
	}
	return ms, resumer, nil
}

func (s *Server) handleSessionTasks(ctx context.Context, params json.RawMessage) (SessionTasksResult, *RPCError) {
	var p SessionTasksParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return SessionTasksResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	_, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return SessionTasksResult{}, rpcErr
	}
	result, err := resumer.Tasks(ctx)
	if err != nil {
		return SessionTasksResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	if result.Tasks == nil {
		result.Tasks = []SessionTaskInfo{}
	}
	return result, nil
}

func (s *Server) handleSessionSignalTask(ctx context.Context, params json.RawMessage) (SessionSignalTaskResult, *RPCError) {
	var p SessionSignalTaskParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" || p.TaskID <= 0 || p.Key == "" {
		return SessionSignalTaskResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId, taskId and key are required"}
	}
	_, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return SessionSignalTaskResult{}, rpcErr
	}
	result, err := resumer.SignalTask(ctx, p.TaskID, p.Key, p.Value)
	if err != nil {
		return SessionSignalTaskResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	return SessionSignalTaskResult{Result: result}, nil
}

func (s *Server) handleResumeTurn(ctx context.Context, params json.RawMessage) (PromptResult, *RPCError, func()) {
	var p SessionResumeTurnParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}, nil
	}
	ms, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return PromptResult{}, rpcErr, nil
	}
	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		return PromptResult{}, rpcErr, nil
	}
	if active, ok := ms.handle.(interface{ Running() bool }); ok && active.Running() {
		finishTurn()
		return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: ErrNotActiveDriver.Error()}, nil
	}

	ms.drivingTurn.Store(true)
	defer ms.drivingTurn.Store(false)
	ms.resetObserverStreamer()

	v2 := s.protocolV2()
	if v2 {
		ms.setForeground(s, "running", "", nil, nil)
	}

	snapshot := ms.handle.Snapshot()
	streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	if v2 {
		streamer.emitUserMessages = true
		streamer.skipUserMessage = ms.consumeEchoedUserMessage
	}
	ms.setStreamer(streamer)
	unsubscribe := ms.handle.Subscribe(streamer.onEvent)
	resumeErr := resumer.ResumeTurn(turnCtx)
	unsubscribe()
	ms.setStreamer(nil)

	if errors.Is(resumeErr, ErrNotActiveDriver) {
		if v2 {
			if active, ok := ms.handle.(interface{ Running() bool }); ok && active.Running() {
				ms.observerMu.Lock()
				ms.observerRunning = true
				ms.observerMu.Unlock()
			}
		}
		finishTurn()
		return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: resumeErr.Error()}, nil
	}

	var (
		res    PromptResult
		resErr *RPCError
	)
	switch {
	case turnCtx.Err() != nil || errors.Is(resumeErr, context.Canceled) || streamer.wasAborted():
		res = PromptResult{StopReason: "cancelled", Usage: streamer.usage()}
	case errors.Is(resumeErr, sdk.ErrSessionParked):
		res = PromptResult{StopReason: "parked", Usage: streamer.usage()}
	case resumeErr != nil:
		resErr = &RPCError{Code: ErrCodeInternalError, Message: resumeErr.Error()}
	default:
		res = PromptResult{StopReason: streamer.stopReason(), Usage: streamer.usage()}
	}
	if v2 {
		if resErr != nil {
			ms.setForeground(s, "idle", "error", streamer.usage(), resErr)
		} else {
			ms.setForeground(s, "idle", res.StopReason, res.Usage, nil)
		}
	}
	if v2 {
		if next, ok := ms.popDeferredOrFinish(turnCtx); ok {
			return res, resErr, func() { s.runPromptV2(turnCtx, ms, next, false, finishTurn) }
		}
	}
	finishTurn()
	return res, resErr, nil
}

// acceptPromptV2 acknowledges an ACP v2 session/prompt and drives the turn in
// the background. The acknowledgement is written before any session update, so
// the client always learns the message id of a turn before it can observe the
// turn finish.
func (s *Server) acceptPromptV2(ctx context.Context, req inboundFrame) {
	var p PromptParams
	if err := json.Unmarshal(req.Params, &p); err != nil {
		_ = s.transport.SendError(req.ID, ErrCodeInvalidParams, "invalid session/prompt params: "+err.Error(), nil)
		return
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		_ = s.transport.SendError(req.ID, ErrCodeResourceNotFound, "session not found", nil)
		return
	}
	msg, err := contentBlocksToAgentMessage(p.Prompt)
	if err != nil {
		_ = s.transport.SendError(req.ID, ErrCodeInvalidParams, err.Error(), nil)
		return
	}
	if p.Delivery != "" && p.Delivery != "follow_up" && p.Delivery != "steer" {
		if err := s.transport.SendError(req.ID, ErrCodeInvalidParams, "invalid prompt delivery", nil); err != nil {
			_, _ = fmt.Fprintln(s.stderr, err)
		}
		return
	}
	ctx = s.turnContext(ctx)
	messageID := newShortID()
	if p.Delivery == "steer" {
		s.steerV2(ctx, req, ms, p, msg, messageID)
		return
	}
	if active, ok := ms.handle.(interface{ Running() bool }); ok && active.Running() {
		s.queueFollowUpV2(ctx, req, ms, p, msg, messageID)
		return
	}

	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		// A foreground turn already owns the session: queue this input as a
		// follow-up generation instead of rejecting the prompt as busy.
		s.queueFollowUpV2(ctx, req, ms, p, msg, messageID)
		return
	}
	if s.ClientCapabilities().DetachOnDisconnect {
		turnCtx = ms.trackPromptAdmission(turnCtx)
	}
	if err := s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID}); err != nil {
		_, _ = fmt.Fprintf(s.stderr, "acp prompt acknowledgement: %v\n", err)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer MarkPromptAdmitted(turnCtx)
		s.runPromptV2(turnCtx, ms, queuedPromptV2{params: p, msg: msg, messageID: messageID}, true, finishTurn)
	}()
}

// queueFollowUpV2 hands a mid-run prompt to the session's follow-up queue. The
// queued input is answered by a separate generation, so it never rewinds the
// running one.
func (s *Server) queueFollowUpV2(ctx context.Context, req inboundFrame, ms *managedSession, p PromptParams, msg agent.Message, messageID string) {
	queuer, ok := ms.handle.(FollowUpQueuer)
	if !ok {
		_ = s.transport.SendError(req.ID, ErrCodeInternalError, "session already has an active prompt and does not accept follow-up input", nil)
		return
	}
	// Record the echo fingerprint BEFORE calling FollowUp so that even if the
	// peer driver dequeues and broadcasts EventMessageEnd{Role:"user"} before
	// echoUserPromptV2 finishes writing below, watchObserver skips the duplicate.
	echoFP, hasEchoFP := ms.recordEchoedUserMessage(msg)
	if err := queuer.FollowUp(ctx, msg); err != nil {
		if errors.Is(err, sdk.ErrIdle) {
			// The foreground turn either has not entered its durable generation
			// yet (pipelined prompts, slash command) or just exited it. Defer on
			// the turn slot or take ownership of a fresh turn atomically.
			var peerDone <-chan struct{}
			if turn, ok := ms.handle.(interface{ TurnDone() <-chan struct{} }); ok {
				peerDone = turn.TurnDone()
			}
			next := queuedPromptV2{
				params:       p,
				msg:          msg,
				messageID:    messageID,
				echoRecorded: true,
				echoFP:       echoFP,
				hasEchoFP:    hasEchoFP,
			}
			queued, turnCtx, finishTurn, ackReady := ms.deferOrBeginTurn(ctx, next, s.ClientCapabilities().DetachOnDisconnect)
			if err := s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID}); err != nil {
				_, _ = fmt.Fprintf(s.stderr, "acp follow-up acknowledgement: %v\n", err)
			}
			if queued {
				s.echoUserPromptV2(p.SessionID, messageID, p.Prompt)
				close(ackReady)
				return
			}
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer MarkPromptAdmitted(turnCtx)
				if peerDone != nil {
					select {
					case <-peerDone:
					case <-turnCtx.Done():
						ms.discardEchoedUserFingerprint(echoFP, hasEchoFP)
						finishTurn()
						return
					case <-s.serveDone:
						ms.discardEchoedUserFingerprint(echoFP, hasEchoFP)
						finishTurn()
						return
					}
				}
				s.runPromptV2(turnCtx, ms, next, true, finishTurn)
			}()
			return
		}
		ms.discardEchoedUserFingerprint(echoFP, hasEchoFP)
		if sendErr := s.transport.SendError(req.ID, ErrCodeInternalError, err.Error(), nil); sendErr != nil && !errors.Is(sendErr, io.ErrClosedPipe) {
			_, _ = fmt.Fprintf(s.stderr, "acp follow-up error: %v\n", sendErr)
		}
		return
	}
	if err := s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID}); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		_, _ = fmt.Fprintf(s.stderr, "acp follow-up acknowledgement: %v\n", err)
	}
	s.echoUserPromptV2(p.SessionID, messageID, p.Prompt)
}

// runPromptV2 executes one accepted ACP v2 turn and closes its foreground state.
func (s *Server) runPromptV2(turnCtx context.Context, ms *managedSession, current queuedPromptV2, echoCurrent bool, finishTurn func()) {
	defer finishTurn()
	ms.drivingTurn.Store(true)
	defer ms.drivingTurn.Store(false)
	ms.resetObserverStreamer()
	local := s.ClientCapabilities().DuraLocal

	for turnCtx.Err() == nil {
		if !waitPromptAckReady(turnCtx, current) {
			ms.discardEchoedUserFingerprint(current.echoFP, current.hasEchoFP)
			return
		}
		p := current.params
		if echoCurrent {
			if !current.echoRecorded {
				current.echoFP, current.hasEchoFP = ms.recordEchoedUserMessage(current.msg)
				current.echoRecorded = true
			}
			s.echoUserPromptV2(p.SessionID, current.messageID, p.Prompt)
		}
		ms.setForeground(s, "running", "", nil, nil)

		snapshot := ms.handle.Snapshot()
		streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
		streamer.emitUserMessages = true
		streamer.skipUserMessage = ms.consumeEchoedUserMessage
		ms.setStreamer(streamer)
		unsubscribe := ms.handle.Subscribe(streamer.onEvent)

		outcome := s.drivePromptV2(turnCtx, ms, current, streamer)
		for !outcome.handedOff && outcome.err == nil && outcome.stopReason != "cancelled" && outcome.stopReason != "parked" && turnCtx.Err() == nil {
			next, ok := ms.popDeferredPrompt()
			if !ok {
				break
			}
			if !waitPromptAckReady(turnCtx, next) {
				ms.discardEchoedUserFingerprint(next.echoFP, next.hasEchoFP)
				break
			}
			outcome = s.drivePromptV2(turnCtx, ms, next, streamer)
		}

		// Detach the turn streamer before handoff or reporting idle so no
		// trailing chunk or usage update can race after state transitions.
		unsubscribe()
		ms.setStreamer(nil)

		if outcome.handedOff {
			var resumeNext *queuedPromptV2
			for turnCtx.Err() == nil {
				next, ok := ms.popDeferredPrompt()
				if !ok {
					break
				}
				if !waitPromptAckReady(turnCtx, next) {
					ms.discardEchoedUserFingerprint(next.echoFP, next.hasEchoFP)
					break
				}
				if queuer, ok := ms.handle.(FollowUpQueuer); ok {
					if err := queuer.FollowUp(turnCtx, next.msg); err == nil {
						continue
					} else if !errors.Is(err, sdk.ErrIdle) {
						ms.discardEchoedUserFingerprint(next.echoFP, next.hasEchoFP)
						ms.setForeground(s, "idle", "error", nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()})
						return
					}
				}
				resumeNext = &next
				break
			}
			if resumeNext != nil {
				current, echoCurrent = *resumeNext, false
				continue
			}
			ms.observerMu.Lock()
			ms.observerRunning = true
			ms.observerMu.Unlock()
			ms.drivingTurn.Store(false)
			if active, ok := ms.handle.(interface{ Running() bool }); ok && !active.Running() {
				ms.observerMu.Lock()
				stillRunning := ms.observerRunning
				if stillRunning {
					ms.observerRunning = false
					ms.observerStreamer = nil
				}
				ms.observerMu.Unlock()
				if stillRunning {
					ms.setForeground(s, "idle", "end_turn", nil, nil)
				}
			}
			return
		}

		ms.setForeground(s, "idle", outcome.stopReason, outcome.usage, outcome.err)
		next, ok := ms.popDeferredOrFinish(turnCtx)
		if local {
			update := LocalTurnFinished{SessionUpdate: "dura_turn_finished", MessageID: current.messageID, StopReason: outcome.stopReason, Error: outcome.err}
			if err := s.sendUpdate(p.SessionID, update, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				_, _ = fmt.Fprintf(s.stderr, "acp terminal event: %v\n", err)
			}
		}
		if !ok {
			return
		}
		current, echoCurrent = next, false
	}
}

// promptOutcome is the terminal state an ACP v2 turn reports in its closing
// state_update.
type promptOutcome struct {
	stopReason string
	usage      *Usage
	err        *RPCError
	handedOff  bool
}

// drivePromptV2 runs the turn (slash command or model prompt) and maps its
// outcome onto the ACP v2 terminal state.
func (s *Server) drivePromptV2(turnCtx context.Context, ms *managedSession, current queuedPromptV2, streamer *turnStreamer) promptOutcome {
	p := current.params
	msg := current.msg
	if slashHandler, ok := ms.handle.(SlashCommandHandler); ok && len(p.Prompt) == 1 && p.Prompt[0].Type == "text" {
		if trimmed := strings.TrimSpace(p.Prompt[0].Text); strings.HasPrefix(trimmed, "/") {
			res, handled, cmdErr := slashHandler.ExecuteSlashCommand(turnCtx, trimmed)
			if handled {
				ms.discardEchoedUserFingerprint(current.echoFP, current.hasEchoFP)
				switch {
				case turnCtx.Err() != nil || errors.Is(cmdErr, context.Canceled):
					return promptOutcome{stopReason: "cancelled", usage: streamer.usage()}
				case cmdErr != nil:
					return promptOutcome{stopReason: "error", usage: streamer.usage(), err: &RPCError{Code: ErrCodeInternalError, Message: cmdErr.Error()}}
				}
				if res.Text != "" {
					_ = s.sendUpdate(p.SessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     newShortID(),
						Content:       ContentBlock{Type: "text", Text: res.Text},
					}, nil)
				}
				if res.Snapshot != nil {
					s.sendConfigOptionsV2(p.SessionID, res.Snapshot.ConfigOptions)
				}
				return promptOutcome{stopReason: "end_turn", usage: streamer.usage()}
			}
		}
	}

	var promptErr error
	for {
		promptErr = ms.handle.Prompt(turnCtx, msg)
		if !errors.Is(promptErr, ErrNotActiveDriver) {
			break
		}
		queuer, canQueue := ms.handle.(FollowUpQueuer)
		if !canQueue {
			break
		}
		if fuErr := queuer.FollowUp(turnCtx, msg); fuErr == nil {
			// Another connection won the entry/takeover race and accepted our
			// prompt into its follow-up queue; hand off cleanly to observer mode.
			return promptOutcome{handedOff: true}
		} else if !errors.Is(fuErr, sdk.ErrIdle) {
			promptErr = fuErr
			break
		}
		var peerDone <-chan struct{}
		if turn, ok := ms.handle.(interface{ TurnDone() <-chan struct{} }); ok {
			peerDone = turn.TurnDone()
		}
		if peerDone == nil {
			select {
			case <-turnCtx.Done():
				promptErr = turnCtx.Err()
			case <-s.serveDone:
				promptErr = context.Canceled
			case <-time.After(5 * time.Millisecond):
				continue
			}
			break
		}
		select {
		case <-peerDone:
		case <-turnCtx.Done():
			promptErr = turnCtx.Err()
		case <-s.serveDone:
			promptErr = context.Canceled
		}
		if turnCtx.Err() != nil || !errors.Is(promptErr, ErrNotActiveDriver) {
			break
		}
	}

	if promptErr != nil {
		ms.discardEchoedUserFingerprint(current.echoFP, current.hasEchoFP)
	}
	switch {
	case turnCtx.Err() != nil || errors.Is(promptErr, context.Canceled) || streamer.wasAborted():
		return promptOutcome{stopReason: "cancelled", usage: streamer.usage()}
	case errors.Is(promptErr, sdk.ErrSessionParked):
		return promptOutcome{stopReason: "parked", usage: streamer.usage()}
	case promptErr != nil:
		return promptOutcome{stopReason: "error", usage: streamer.usage(), err: &RPCError{Code: ErrCodeInternalError, Message: promptErr.Error()}}
	default:
		return promptOutcome{stopReason: streamer.stopReason(), usage: streamer.usage()}
	}
}

// echoUserPromptV2 replays the accepted input back to the client, tagged with
// the message id the acknowledgement returned.
func (s *Server) echoUserPromptV2(sessionID, messageID string, blocks []ContentBlock) {
	for _, block := range blocks {
		echo, ok := echoableContentBlock(block)
		if !ok {
			continue
		}
		_ = s.sendUpdate(sessionID, MessageChunkUpdate{
			SessionUpdate: "user_message_chunk",
			MessageID:     messageID,
			Content:       echo,
		}, nil)
	}
}

// echoableContentBlock reports whether an incoming prompt block can be echoed
// back verbatim as a user message chunk.
func echoableContentBlock(block ContentBlock) (ContentBlock, bool) {
	switch block.Type {
	case "text":
		if strings.TrimSpace(block.Text) == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "text", Text: block.Text}, true
	case "image":
		if block.Data == "" || block.MIMEType == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "image", Data: block.Data, MIMEType: block.MIMEType}, true
	case "resource":
		if block.Resource == nil {
			return ContentBlock{}, false
		}
		return block, true
	case "resource_link":
		if block.URI == "" {
			return ContentBlock{}, false
		}
		return block, true
	default:
		return ContentBlock{}, false
	}
}

func (ms *managedSession) beginTurn(ctx context.Context) (context.Context, func(), *RPCError) {
	ms.turnMu.Lock()
	if ms.turnActive {
		ms.turnMu.Unlock()
		return nil, nil, &RPCError{Code: ErrCodeInternalError, Message: "session already has an active prompt"}
	}
	turnCtx, finish := ms.beginTurnLocked(ctx)
	ms.turnMu.Unlock()
	return turnCtx, finish, nil
}

func (ms *managedSession) beginTurnLocked(ctx context.Context) (context.Context, func()) {
	turnCtx, cancelTurn := context.WithCancel(ctx)
	turnDone := make(chan struct{})
	ms.turnActive = true
	ms.turnCancel = cancelTurn
	ms.turnDone = turnDone
	var finishOnce sync.Once
	finish := func() {
		finishOnce.Do(func() {
			ms.turnMu.Lock()
			ms.clearTurnLocked(cancelTurn, turnDone)
			ms.turnMu.Unlock()
		})
	}
	ms.turnFinishLocked = func() {
		finishOnce.Do(func() {
			ms.clearTurnLocked(cancelTurn, turnDone)
		})
	}
	return turnCtx, finish
}

func (ms *managedSession) clearTurnLocked(cancelTurn context.CancelFunc, turnDone chan struct{}) {
	cancelTurn()
	ms.turnActive = false
	ms.turnCancel = nil
	ms.turnDone = nil
	ms.turnFinishLocked = nil
	ms.deferredPrompts = nil
	close(turnDone)
}

func (ms *managedSession) deferOrBeginTurn(ctx context.Context, next queuedPromptV2, detachOnDisconnect bool) (queued bool, turnCtx context.Context, finish func(), ackReady chan struct{}) {
	ms.turnMu.Lock()
	if ms.turnActive {
		ackReady = make(chan struct{})
		next.ackReady = ackReady
		ms.deferredPrompts = append(ms.deferredPrompts, next)
		ms.turnMu.Unlock()
		return true, nil, nil, ackReady
	}
	turnCtx, finish = ms.beginTurnLocked(ctx)
	if detachOnDisconnect {
		// Install the admission gate before the acknowledgement so an immediate
		// client disconnect waits for this takeover turn instead of detaching
		// before its prompt is admitted.
		turnCtx = ms.trackPromptAdmissionLocked(turnCtx)
	}
	ms.turnMu.Unlock()
	return false, turnCtx, finish, nil
}

// waitPromptAckReady blocks consumption of a deferred prompt until its
// acknowledgement and echo have been written (or the turn is canceled).
func waitPromptAckReady(turnCtx context.Context, prompt queuedPromptV2) bool {
	if prompt.ackReady == nil {
		return true
	}
	select {
	case <-prompt.ackReady:
		return true
	case <-turnCtx.Done():
		return false
	}
}

func (ms *managedSession) popDeferredPrompt() (queuedPromptV2, bool) {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	if len(ms.deferredPrompts) == 0 {
		return queuedPromptV2{}, false
	}
	next := ms.deferredPrompts[0]
	ms.deferredPrompts = ms.deferredPrompts[1:]
	return next, true
}

func (ms *managedSession) popDeferredOrFinish(ctx context.Context) (queuedPromptV2, bool) {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	if ctx.Err() == nil && len(ms.deferredPrompts) > 0 {
		next := ms.deferredPrompts[0]
		ms.deferredPrompts = ms.deferredPrompts[1:]
		return next, true
	}
	if ms.turnFinishLocked != nil {
		ms.turnFinishLocked()
	}
	return queuedPromptV2{}, false
}

// activeTurn reports whether a foreground turn currently owns the session.
func (ms *managedSession) activeTurn() bool {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	return ms.turnActive
}

// setForeground records the ACP v2 foreground state and pushes a state_update.
func (ms *managedSession) setForeground(s *Server, state, stopReason string, usage *Usage, rpcErr *RPCError) {
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()
	ms.foreground = state
	ms.stopReason = stopReason
	ms.usage = usage
	ms.stateErr = rpcErr
	if state == "idle" {
		ms.requiresActionCount = 0
	}
	ms.sendStateUpdateLocked(s)
}

// beginRequiresAction moves the foreground to "requires_action" while the agent
// waits for the client (tool approval, elicitation). Concurrent waiters are
// ref-counted so the foreground only returns to "running" once every pending
// request finishes; a late restore after the turn ended is a no-op.
func (ms *managedSession) beginRequiresAction(s *Server) func() {
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()
	if !ms.activeTurn() {
		return func() {}
	}
	ms.requiresActionCount++
	if ms.requiresActionCount == 1 {
		ms.foreground = "requires_action"
		ms.stopReason = ""
		ms.usage = nil
		ms.stateErr = nil
		ms.sendStateUpdateLocked(s)
	}
	var restoreOnce sync.Once
	return func() {
		restoreOnce.Do(func() {
			ms.stateMu.Lock()
			defer ms.stateMu.Unlock()
			if ms.requiresActionCount > 0 {
				ms.requiresActionCount--
			}
			if ms.requiresActionCount != 0 || ms.foreground != "requires_action" || !ms.activeTurn() {
				return
			}
			ms.foreground = "running"
			ms.sendStateUpdateLocked(s)
		})
	}
}

// sendStateUpdateLocked writes one state_update frame. Callers must hold
// stateMu so the frame order matches the state transitions.
func (ms *managedSession) sendStateUpdateLocked(s *Server) {
	state := ms.foreground
	if state == "" {
		state = "idle"
	}
	_ = s.sendUpdate(ms.handle.ID(), StateUpdateNotification{
		SessionUpdate: "state_update",
		State:         state,
		StopReason:    ms.stopReason,
		Usage:         ms.usage,
		Error:         ms.stateErr,
		Background:    ms.backgroundLocked(),
	}, nil)
}

// backgroundLocked projects the live subagent set into a deterministically
// ordered background list. Callers must hold stateMu.
func (ms *managedSession) backgroundLocked() []BackgroundItem {

	ids := make([]string, 0, len(ms.subagents))
	for id := range ms.subagents {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	items := make([]BackgroundItem, 0, len(ids))
	for _, id := range ids {
		items = append(items, BackgroundItem{Type: "subagent", SessionID: id})
	}
	if processes, ok := ms.handle.(interface{ BackgroundProcesses() []BackgroundItem }); ok {
		items = append(items, processes.BackgroundProcesses()...)
	}
	return items
}

// watchSubagents subscribes the session to its own lifecycle events for the
// whole connection lifetime, so a subagent that finishes after its foreground
// turn went idle still reaches the client.
func (ms *managedSession) watchSubagents(s *Server) {
	unsubscribe := ms.handle.Subscribe(func(ev agent.Event) {
		if ev.Type != agent.EventSubagentStart && ev.Type != agent.EventSubagentEnd {
			return
		}
		ms.handleSubagentEvent(s, ev)
	})
	var processOff func()
	if processes, ok := ms.handle.(interface{ WatchBackgroundProcesses(func()) func() }); ok {
		change := make(chan struct{}, 1)
		done := make(chan struct{})
		stop := processes.WatchBackgroundProcesses(func() {
			select {
			case change <- struct{}{}:
			default:
			}
		})
		processOff = func() {
			stop()
			close(done)
		}
		go func() {
			for {
				select {
				case <-done:
					return
				case <-change:
					ms.stateMu.Lock()
					select {
					case <-done:
					default:
						ms.sendStateUpdateLocked(s)
					}
					ms.stateMu.Unlock()
				}
			}
		}()
	}
	ms.stateMu.Lock()
	ms.processOff = processOff
	ms.subagentOff = unsubscribe
	ms.stateMu.Unlock()
}

// watchObserver subscribes the attached session for live updates. DuraLocal
// clients continue receiving raw dura_event notifications; standard ACP clients
// receive translated session/update notifications whenever another connection
// or background worker drives the session (!drivingTurn).
func (ms *managedSession) watchObserver(s *Server) {
	local := s.ClientCapabilities().DuraLocal
	off := ms.handle.Subscribe(func(ev agent.Event) {
		if local {
			if err := s.sendUpdate(ms.handle.ID(), LocalEvent{SessionUpdate: "dura_event", Event: ev, ToolPreview: ev.ToolPreview}, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				_, _ = fmt.Fprintf(s.stderr, "acp event stream: %v\n", err)
			}
			return
		}
		if ms.drivingTurn.Load() {
			return
		}
		ms.handleObservedEvent(s, ev)
	})
	ms.observerMu.Lock()
	prev := ms.observerOff
	ms.observerOff = off
	ms.observerMu.Unlock()
	if prev != nil {
		prev()
	}
}

// releaseObserver detaches the persistent observer subscription and resets any
// in-progress observer streaming state.
func (ms *managedSession) releaseObserver() {
	ms.observerMu.Lock()
	off := ms.observerOff
	ms.observerOff = nil
	ms.observerStreamer = nil
	ms.observerRunning = false
	ms.observerMu.Unlock()
	ms.echoMu.Lock()
	ms.echoedUserMsgs = nil
	ms.echoMu.Unlock()
	if off != nil {
		off()
	}
}

// resetObserverStreamer clears observer turn state and synchronises with any
// in-flight observer callback before a foreground turn takes over streaming.
func (ms *managedSession) resetObserverStreamer() {
	ms.observerMu.Lock()
	ms.observerStreamer = nil
	ms.observerRunning = false
	ms.observerMu.Unlock()
}

func (ms *managedSession) handleObservedEvent(s *Server, ev agent.Event) {
	ms.observerMu.Lock()
	defer ms.observerMu.Unlock()

	if ms.drivingTurn.Load() {
		return
	}

	switch ev.Type {
	case agent.EventAgentStart:
		ms.observerStreamer = newObserverTurnStreamer(s, ms)
		if s.protocolV2() && !ms.observerRunning {
			ms.observerRunning = true
			ms.setForeground(s, "running", "", nil, nil)
		}

	case agent.EventAgentEnd:
		ts := ms.observerStreamer
		wasRunning := ms.observerRunning
		ms.observerStreamer = nil
		ms.observerRunning = false
		if ts == nil && !wasRunning {
			return
		}
		if s.protocolV2() {
			stopReason, usage, rpcErr := observedTurnOutcome(ev, ts)
			ms.setForeground(s, "idle", stopReason, usage, rpcErr)
		}

	case agent.EventTurnStart,
		agent.EventMessageStart,
		agent.EventMessageDelta,
		agent.EventMessageEnd,
		agent.EventToolExecutionStart,
		agent.EventToolExecutionDelta,
		agent.EventToolExecutionEnd,
		agent.EventTurnEnd:
		if ms.observerStreamer == nil {
			ms.observerStreamer = newObserverTurnStreamer(s, ms)
		}
		if s.protocolV2() && !ms.observerRunning {
			ms.observerRunning = true
			ms.setForeground(s, "running", "", nil, nil)
		}
		ms.observerStreamer.onEvent(ev)

	case agent.EventCompactionStart, agent.EventCompactionEnd:
		if ms.observerStreamer == nil {
			ms.observerStreamer = newObserverTurnStreamer(s, ms)
		}
		ms.observerStreamer.onEvent(ev)
	}
}

// releaseSubagentWatch detaches the lifecycle subscription.
func (ms *managedSession) releaseSubagentWatch() {
	ms.stateMu.Lock()
	unsubscribe := ms.subagentOff
	processOff := ms.processOff
	ms.subagentOff = nil
	ms.processOff = nil
	ms.stateMu.Unlock()
	if unsubscribe != nil {
		unsubscribe()
	}
	if processOff != nil {
		processOff()
	}
}

// handleSubagentEvent keeps the background set and the two frames it appears in
// consistent: subagent_update first, then a state_update whose background names
// the subagent.
func (ms *managedSession) handleSubagentEvent(s *Server, ev agent.Event) {
	subagentID := strings.TrimSpace(ev.SubagentID)
	if subagentID == "" {
		return
	}
	sessionID := ms.handle.ID()
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()

	switch ev.Type {
	case agent.EventSubagentStart:
		title := ev.Title
		if title == "" {
			title = subagentID
		}
		_ = s.sendUpdate(sessionID, SubagentUpdateNotification{
			SessionUpdate: "subagent_update",
			SessionID:     subagentID,
			Title:         title,
			CWD:           ev.CWD,
			State:         SubagentState{State: "running"},
		}, nil)
		if ms.subagents == nil {
			ms.subagents = make(map[string]subagentBackground)
		}
		ms.subagents[subagentID] = subagentBackground{title: title, cwd: ev.CWD}
		ms.sendStateUpdateLocked(s)
	case agent.EventSubagentEnd:
		tracked, known := ms.subagents[subagentID]
		delete(ms.subagents, subagentID)
		title, cwd := ev.Title, ev.CWD
		if known {
			if title == "" {
				title = tracked.title
			}
			if cwd == "" {
				cwd = tracked.cwd
			}
		}
		if title == "" {
			title = subagentID
		}
		state := SubagentState{State: "idle", StopReason: subagentStopReason(ev)}
		if ev.Error != "" {
			state.Error = &RPCError{Code: ErrCodeInternalError, Message: ev.Error}
		}
		_ = s.sendUpdate(sessionID, SubagentUpdateNotification{
			SessionUpdate: "subagent_update",
			SessionID:     subagentID,
			Title:         title,
			CWD:           cwd,
			State:         state,
		}, nil)
		ms.sendStateUpdateLocked(s)
	}
}

// subagentStopReason maps a subagent end event onto an ACP stop reason.
func subagentStopReason(ev agent.Event) string {
	switch strings.TrimSpace(ev.StopReason) {
	case "end_turn", "max_tokens", "refusal", "cancelled", "error":
		return strings.TrimSpace(ev.StopReason)
	case "completed":
		return "end_turn"
	case "canceled", "cancelled_by_user":
		return "cancelled"
	}
	if ev.Error != "" {
		return "error"
	}
	return "end_turn"
}
