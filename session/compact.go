package session

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// ErrNothingToCompact indicates that the requested retained context leaves
// no older conversation to summarize.
var ErrNothingToCompact = errors.New("session has no older conversation to compact")

// Compact summarizes the older model context while retaining at least keepLast
// recent messages and complete tool-call groups. The original entries remain
// in the branch tree. A failed summary leaves the active context unchanged.
func (s *Session) Compact(ctx context.Context, keepLast int) (err error) {
	if keepLast < 0 {
		return errors.New("keepLast must be non-negative")
	}
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: compactionReason(ctx)}
	defer func() {
		end.Aborted = compactionAborted(err)
		s.finish(op, end, err)
	}()
	provider, model := s.acquireProvider()
	defer s.releaseRequest()
	return s.compact(op.ctx, keepLast, model, provider, &end, end.Reason == "overflow")
}

func (s *Session) compactInTurn(ctx context.Context, keepLast int, model string, provider agent.Provider, willRetry bool) (err error) {
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: compactionReason(ctx)}
	defer func() {
		if errors.Is(err, ErrNothingToCompact) {
			return
		}
		if err != nil {
			end.Error = err.Error()
			end.Aborted = compactionAborted(err)
		}
		s.emit(end)
	}()
	return s.compact(ctx, keepLast, model, provider, &end, willRetry)
}

func compactionAborted(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, agent.ErrHookCanceled)
}

func (s *Session) compact(ctx context.Context, keepLast int, model string, provider agent.Provider, end *agent.Event, willRetry bool) error {
	s.mu.Lock()
	items := s.history.context(s.history.head())
	s.mu.Unlock()
	if len(items) == 0 {
		return ErrNothingToCompact
	}
	messages := make([]agent.Message, len(items))
	for i, item := range items {
		messages[i] = cloneMessage(item.message)
	}
	if len(pendingToolCalls(messages)) != 0 {
		return errors.New("resume the interrupted tool exchange before compacting")
	}
	if messages[len(messages)-1].Role != "assistant" {
		// Keep a pending user message or tool result available for Resume.
		keepLast = max(keepLast, 1)
	}
	cut := max(0, len(items)-keepLast)
	for cut > 0 && cut < len(items) && items[cut].message.Role == "tool" {
		cut--
	}
	if cut == 0 || (cut == 1 && items[0].summary) {
		return ErrNothingToCompact
	}
	event := agent.CompactionEvent{
		Reason: end.Reason, WillRetry: willRetry, CustomInstructions: compactionInstructions(ctx),
		TokensBefore: EstimateInputTokens(agent.Request{Messages: messages}), Messages: messages,
	}
	if cut < len(items) {
		event.FirstKeptEntryID = items[cut].entryID
	}
	entry, err := s.compactWithLifecycle(ctx, provider, model, event, messages[:cut])
	if err != nil {
		return err
	}
	end.EntryID, end.StopReason, end.Usage = entry.ID, entry.StopReason, entry.Usage
	end.WillRetry = willRetry
	end.FirstKeptEntryID = event.FirstKeptEntryID
	end.TokensBefore = event.TokensBefore
	end.EstimatedTokensAfter = EstimateInputTokens(agent.Request{Messages: s.Messages()})
	message := textMessage("user", "Summary of earlier conversation:\n"+entry.Compaction.Summary)
	end.Message = &message
	return nil
}

func summarize(ctx context.Context, provider agent.Provider, model string, messages []agent.Message) (string, agent.Reply, error) {
	content, reply, err := summarizeOnce(ctx, provider, model, messages)
	if !IsContextOverflow(err) {
		return content, reply, err
	}

	// Split only between complete tool groups. Retrying summaries never
	// dispatches tools because the summary request declares none.
	middle := len(messages) / 2
	for middle > 0 && messages[middle].Role == "tool" {
		middle--
	}
	if middle == 0 && len(messages) > 1 {
		middle = len(messages) / 2
		for middle < len(messages) && messages[middle].Role == "tool" {
			middle++
		}
	}
	if middle == 0 || middle == len(messages) {
		return "", agent.Reply{}, err
	}
	first, firstReply, err := summarize(ctx, provider, model, messages[:middle])
	if err != nil {
		return "", agent.Reply{}, err
	}
	second, secondReply, err := summarize(ctx, provider, model, messages[middle:])
	if err != nil {
		return "", agent.Reply{}, err
	}
	content, reply, err = summarizeOnce(ctx, provider, model, []agent.Message{
		textMessage("user", first), textMessage("user", second),
	})
	for _, usage := range []agent.Usage{firstReply.Usage, secondReply.Usage} {
		reply.Usage.Input += usage.Input
		reply.Usage.Output += usage.Output
		reply.Usage.CacheRead += usage.CacheRead
		reply.Usage.CacheWrite += usage.CacheWrite
	}
	return content, reply, err
}

func summarizeOnce(ctx context.Context, provider agent.Provider, model string, messages []agent.Message) (string, agent.Reply, error) {
	prompt := "Summarize the conversation above for a later turn. Preserve the user's goals, decisions, constraints, important tool results, and pending work. Keep the summary concise."
	if instructions := strings.TrimSpace(compactionInstructions(ctx)); instructions != "" {
		prompt += "\n\nAdditional instructions: " + instructions
	}
	prefix := append(messages[:len(messages):len(messages)], textMessage("user", prompt))
	reply, err := provider.Stream(ctx, agent.Request{
		Model: model, System: "You summarize conversation history for continuity.", Messages: prefix,
	}, func(agent.Block) error { return ctx.Err() })
	if ctx.Err() != nil {
		return "", agent.Reply{}, ctx.Err()
	}
	if err != nil {
		return "", agent.Reply{}, fmt.Errorf("summarize session: %w", err)
	}
	if ContextOverflowReason(reply.StopReason) {
		return "", agent.Reply{}, fmt.Errorf("summarize session: %w", ErrContextOverflow)
	}
	if failedReply(reply.StopReason) || truncated(reply.StopReason) {
		return "", agent.Reply{}, fmt.Errorf("summary stopped with reason %q", reply.StopReason)
	}
	var summary strings.Builder
	for _, block := range reply.Content {
		if block.Type == "text" {
			summary.WriteString(block.Text)
		}
	}
	content := strings.TrimSpace(summary.String())
	if content == "" {
		return "", agent.Reply{}, errors.New("model returned an empty compaction summary")
	}
	return content, reply, nil
}

type compactionReasonKey struct{}

func WithCompactionReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, compactionReasonKey{}, reason)
}

func compactionReason(ctx context.Context) string {
	if reason, ok := ctx.Value(compactionReasonKey{}).(string); ok {
		return reason
	}
	return "manual"
}
