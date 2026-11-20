package session

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// Prompt runs a text prompt and any tool or queued turns it produces.
func (s *Session) Prompt(ctx context.Context, text string) error {
	return s.PromptMessage(ctx, textMessage("user", text))
}

// PromptMessage runs a user message containing text and optional images.
func (s *Session) PromptMessage(ctx context.Context, message agent.Message) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	return s.run(ctx, cloneMessage(message))
}

func validatePrompt(message agent.Message) error {
	if message.Role != "user" || message.ToolCallID != "" || message.IsError {
		return errors.New("prompt must be a user message")
	}
	hasInput := false
	for _, block := range message.Content {
		switch block.Type {
		case "text":
			hasInput = hasInput || strings.TrimSpace(block.Text) != ""
		case "image":
			hasInput = hasInput || (block.MIMEType != "" && block.Data != "")
		default:
			return fmt.Errorf("unsupported prompt block %q", block.Type)
		}
		if len(block.Arguments) > 0 {
			return errors.New("prompt blocks cannot contain tool arguments")
		}
	}
	if !hasInput {
		return errors.New("prompt is empty")
	}
	return nil
}

// Resume requests the next assistant response when the transcript ends in a
// user message, tool results, or a tool call interrupted before its result.
func (s *Session) Resume(ctx context.Context) error {
	return s.run(ctx, agent.Message{})
}

func (s *Session) run(ctx context.Context, input agent.Message) (err error) {
	op, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() { s.finish(op, end, err) }()
	request, catalog, provider := s.request()
	pinned := true
	defer func() {
		if pinned {
			s.releaseRequest()
		}
	}()
	var inputs []agent.Message
	var start agent.AgentStartPatch
	if input.Role != "" {
		input, start, err = PrepareUserRequest(op.ctx, provider, input, request)
		if err != nil {
			return err
		}
		request.Model, err = agent.SelectModel(provider, request.Model, start.Model, start.Thinking)
		if err != nil {
			return fmt.Errorf("before agent start: %w", err)
		}
		if start.ActiveTools != nil {
			request.Tools, err = agent.SelectTools(request.Tools, start.ActiveTools, func(spec agent.ToolSpec) string { return spec.Name })
			if err != nil {
				return fmt.Errorf("before agent start: %w", err)
			}
			catalog = catalog.selectSpecs(request.Tools)
		}
		inputs = append([]agent.Message{input}, start.Messages...)
	}
	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	if err := s.recoverTools(op.ctx); err != nil {
		return err
	}
	if input.Role == "" && !s.continuable() {
		return ErrNoContinuation
	}

	for {
		if start.SystemPrompt != nil {
			request.System = *start.SystemPrompt
		}
		moreTools, postCompact, err := s.turn(op.ctx, inputs, request, catalog, provider, s.controls.ToolExecution())
		if postCompact && op.ctx.Err() == nil {
			s.emit(agent.Event{Type: agent.EventAgentAttemptEnd})
			// The answer completed successfully. Keep it in context even if compaction fails.
			_ = s.compactInTurn(WithCompactionReason(op.ctx, "overflow"), 1, request.Model, provider, false)
		}
		s.releaseRequest()
		pinned = false
		if err != nil {
			return err
		}
		var again bool
		inputs, again = s.next(op, moreTools)
		if !again {
			return op.ctx.Err()
		}
		if postCompact {
			s.emit(agent.Event{Type: agent.EventAgentAttemptStart})
		}
		request, catalog, provider = s.request()
		pinned = true
	}
}

func (s *Session) turn(ctx context.Context, inputs []agent.Message, request agent.Request, catalog *toolCatalog, provider agent.Provider, mode agent.ToolExecutionMode) (moreTools, postCompact bool, err error) {
	s.emit(agent.Event{Type: agent.EventTurnStart})
	turnEnd := agent.Event{Type: agent.EventTurnEnd}
	defer func() {
		if turnEnd.Type == "" {
			return
		}
		if err != nil {
			turnEnd.Error = err.Error()
		}
		s.emit(turnEnd)
	}()
	endAttempt := func(err error, willRetry bool) {
		turnEnd.Type = ""
		s.emit(agent.Event{Type: agent.EventTurnEnd, Error: err.Error()})
		s.emit(agent.Event{Type: agent.EventAgentAttemptEnd, Error: err.Error(), WillRetry: willRetry})
	}
	startAttempt := func() {
		turnEnd = agent.Event{Type: agent.EventTurnEnd}
		s.emit(agent.Event{Type: agent.EventAgentAttemptStart})
		s.emit(agent.Event{Type: agent.EventTurnStart})
	}
	for _, input := range inputs {
		id, err := s.append(ctx, Entry{Type: EntryMessage, Message: &input})
		if err != nil {
			return false, false, err
		}
		s.emit(agent.Event{Type: agent.EventMessageStart, EntryID: id, Message: &input})
		s.emit(agent.Event{Type: agent.EventMessageEnd, EntryID: id, Message: &input})
	}
	if err := ctx.Err(); err != nil {
		return false, false, err
	}

	request.Messages = s.Messages()
	if s.controls.AutoCompaction() && s.autoCompaction.ShouldCompactForModel(request, provider) {
		err := s.compactInTurn(WithCompactionReason(ctx, "threshold"), s.autoCompaction.Retain(), request.Model, provider, false)
		if err == nil {
			request.Messages = s.Messages()
		} else if ctx.Err() != nil {
			return false, false, ctx.Err()
		}
	}
	var retryEnd agent.Event
	report := func(event agent.Event) {
		if event.Type == agent.EventAutoRetryEnd {
			retryEnd = event
			return
		}
		s.emit(event)
	}
	finishRetry := func() {
		if retryEnd.Type != "" {
			s.emit(retryEnd)
			retryEnd = agent.Event{}
		}
	}
	defer finishRetry()
	endOverflowAttempt := func(reply agent.Reply, err error) {
		if err == nil {
			s.emit(agent.Event{
				Type: agent.EventMessageEnd, Message: &agent.Message{Role: "assistant", Content: reply.Content},
				StopReason: reply.StopReason, Usage: &reply.Usage,
			})
			finishRetry()
		}
		endAttempt(overflowError(reply, err), false)
		finishRetry()
	}
	streamEvents := retryEvents{emit: report, failed: func(err error) { endAttempt(err, true) }, restart: startAttempt, retryPartial: true}
	reply, err := s.stream(ctx, request, provider, streamEvents)
	if s.controls.AutoCompaction() && needsOverflowRetry(reply, err) && ctx.Err() == nil {
		recoveryErr := overflowError(reply, err)
		endOverflowAttempt(reply, err)
		compressionErr := s.compactInTurn(WithCompactionReason(ctx, "overflow"), 1, request.Model, provider, true)
		if compressionErr != nil {
			return false, false, errors.Join(recoveryErr, compressionErr)
		}
		request.Messages = s.Messages()
		if ctx.Err() != nil {
			return false, false, ctx.Err()
		}
		startAttempt()
		reply, err = s.stream(ctx, request, provider, streamEvents)
		if needsOverflowRetry(reply, err) && ctx.Err() == nil {
			endOverflowAttempt(reply, err)
			s.emit(OverflowRecoveryFailed(err))
			return false, false, overflowError(reply, err)
		}
	}
	if err != nil {
		if retryEnd.Type != "" && turnEnd.Type != "" {
			endAttempt(err, false)
		}
		return false, false, err
	}
	turnEnd.StopReason, turnEnd.Usage = reply.StopReason, &reply.Usage
	calls, err := agent.PrepareToolCalls(&reply)
	if err != nil {
		return false, false, err
	}
	message := agent.Message{Role: "assistant", Content: reply.Content}
	id, err := s.append(ctx, Entry{
		Type: EntryMessage, Message: &message, StopReason: reply.StopReason, Usage: &reply.Usage,
		ModelUsage: []agent.ModelUsage{reply.AccountedUsage(request.Model)},
	})
	if err != nil {
		return false, false, err
	}
	turnEnd.EntryID, turnEnd.Message = id, &message
	s.emit(agent.Event{
		Type: agent.EventMessageEnd, EntryID: id, Message: &message,
		StopReason: reply.StopReason, Usage: &reply.Usage,
	})
	finishRetry()
	if err := s.executeTools(ctx, catalog, calls, mode); err != nil {
		return false, false, err
	}
	return len(calls) > 0, s.controls.AutoCompaction() && completedOverflow(reply), ctx.Err()
}

func needsOverflowRetry(reply agent.Reply, err error) bool {
	return IsContextOverflow(err) || (err == nil && recoverableLength(reply))
}

func overflowError(reply agent.Reply, err error) error {
	if err != nil {
		return err
	}
	return fmt.Errorf("truncated assistant response: %s", reply.StopReason)
}

func (s *Session) stream(ctx context.Context, request agent.Request, provider agent.Provider, events retryEvents) (agent.Reply, error) {
	var pending deferredRequest
	defer pending.cancel(ctx)
	startMessage := func() {
		s.emit(agent.Event{Type: agent.EventMessageStart, Message: &agent.Message{Role: "assistant"}})
	}
	startMessage()
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	restart := events.restart
	events.restart = func() {
		restart()
		startMessage()
	}
	reply, err := s.controls.streamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		reply, err := pending.stream(ctx, provider, request, emit, s.emit)
		if err == nil && ContextOverflowReason(reply.StopReason) {
			err = fmt.Errorf("%w: %s", ErrContextOverflow, reply.StopReason)
		} else if err == nil {
			switch reply.StopReason {
			case "aborted", "cancelled", "canceled":
				err = context.Canceled
			case "error", "pending":
				err = fmt.Errorf("model stopped with reason %q", reply.StopReason)
			}
		}
		return reply, err
	}, func(block agent.Block) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &block})
		return ctx.Err()
	}, events)
	if ctx.Err() != nil {
		return agent.Reply{}, ctx.Err()
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return agent.Reply{}, context.Canceled
		}
		return agent.Reply{}, fmt.Errorf("stream assistant response: %w", err)
	}
	return reply, nil
}

func failedReply(reason string) bool {
	switch reason {
	case "error", "aborted", "cancelled", "canceled":
		return true
	default:
		return false
	}
}
