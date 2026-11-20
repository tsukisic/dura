package session

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/internal/userinput"
)

// PrepareUserStart applies the initial hooks before the input enters history.
func PrepareUserStart(ctx context.Context, provider agent.Provider, input agent.Message, system string) (agent.Message, agent.AgentStartPatch, error) {
	return PrepareUserRequest(ctx, provider, input, agent.Request{System: system})
}

// PrepareUserRequest exposes the pinned model and tool catalog to submission hooks.
func PrepareUserRequest(ctx context.Context, provider agent.Provider, input agent.Message, request agent.Request) (agent.Message, agent.AgentStartPatch, error) {
	input, err := userinput.Transform(ctx, provider, input, validatePrompt)
	if err != nil {
		return input, agent.AgentStartPatch{}, err
	}
	event := agent.AgentStart{Message: cloneMessage(input), SystemPrompt: request.System}
	event.Model = request.Model
	event.ActiveTools = make([]string, len(request.Tools))
	for i, spec := range request.Tools {
		event.ActiveTools[i] = spec.Name
	}
	patch, err := agent.PrepareAgentStart(ctx, provider, event)
	if err != nil {
		return input, patch, fmt.Errorf("before agent start: %w", err)
	}
	for i, message := range patch.Messages {
		modelMessage, included := ProjectMessage(message)
		if !included || (message.Role != "user" && message.Role != "custom") {
			return input, patch, errors.New("before agent start message must have a user or custom role")
		}
		if err := validatePrompt(modelMessage); err != nil {
			return input, patch, fmt.Errorf("before agent start message: %w", err)
		}
		patch.Messages[i] = cloneMessage(message)
	}
	return input, patch, ctx.Err()
}

// ProjectMessage maps a saved entry to a model-visible message.
func ProjectMessage(message agent.Message) (agent.Message, bool) {
	if message.Role == "custom" {
		message.Role = "user"
	}
	return projectBashMessage(message)
}

func (s *Session) compactWithLifecycle(ctx context.Context, provider agent.Provider, model string, event agent.CompactionEvent, messages []agent.Message) (entry Entry, resultErr error) {
	s.emit(agent.Event{Type: agent.EventCompactionStart, Reason: event.Reason})
	hooks, _ := providercap.Find[agent.CompactionLifecycle](provider)
	if hooks != nil {
		defer func() {
			event.Messages = nil
			if resultErr != nil {
				event.Error = resultErr.Error()
				event.Cancelled = errors.Is(resultErr, agent.ErrHookCanceled) || errors.Is(resultErr, context.Canceled)
			} else {
				event.EntryID, event.Summary, event.Usage = entry.ID, entry.Compaction.Summary, entry.Usage
			}
			hooks.AfterCompaction(event)
		}()
	}
	var patch *agent.CompactionPatch
	if hooks != nil {
		var err error
		patch, err = hooks.BeforeCompaction(ctx, event)
		if err != nil {
			return entry, err
		}
	}
	if err := ctx.Err(); err != nil {
		return entry, err
	}
	summary := ""
	if patch != nil {
		summary = strings.TrimSpace(patch.Summary)
		if summary == "" || (patch.FirstKeptEntryID != nil && *patch.FirstKeptEntryID != event.FirstKeptEntryID) {
			return entry, errors.New("compaction hook requires a nonempty summary and the prepared first kept entry")
		}
		entry.Usage = patch.Usage
		event.FromExtension = true
	} else {
		var reply agent.Reply
		var err error
		summary, reply, err = summarize(ctx, controlledProvider{
			next: provider, controls: s.controls, event: s.emit, reason: event.Reason,
		}, model, messages, &entry.ModelUsage)
		if err != nil {
			return entry, err
		}
		var total agent.Usage
		for _, usage := range entry.ModelUsage {
			total.Add(usage.Tokens)
		}
		entry.StopReason, entry.Usage = reply.StopReason, &total
	}
	entry.Type = EntryCompaction
	entry.Compaction = &Compaction{Summary: summary, FirstKeptID: event.FirstKeptEntryID}
	id, err := s.append(ctx, entry)
	entry.ID = id
	return entry, err
}
