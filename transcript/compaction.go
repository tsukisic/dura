package transcript

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/agent"
)

// ErrNothingToCompact indicates that the requested retained context leaves
// no older conversation to summarize.
var ErrNothingToCompact = errors.New("session has no older conversation to compact")

// CompactionPlan identifies the range to summarize in an active model context.
type CompactionPlan struct {
	FirstKeptID  string
	TokensBefore int
	messages     []agent.Message
	cut          int
}

// PlanCompaction chooses a cut without separating tool calls from their results.
func PlanCompaction(items []ContextMessage, keepLast int) (CompactionPlan, error) {
	if keepLast < 0 {
		return CompactionPlan{}, errors.New("keepLast must be non-negative")
	}
	if len(items) == 0 {
		return CompactionPlan{}, ErrNothingToCompact
	}
	messages := make([]agent.Message, len(items))
	for i, item := range items {
		messages[i] = CloneMessage(item.Message)
	}
	if len(PendingToolCalls(messages)) != 0 {
		return CompactionPlan{}, errors.New("resume the interrupted tool exchange before compacting")
	}
	if messages[len(messages)-1].Role != "assistant" {
		// Keep a pending user message or tool result available for Resume.
		keepLast = max(keepLast, 1)
	}
	cut := max(0, len(items)-keepLast)
	for cut > 0 && cut < len(items) && items[cut].Message.Role == "tool" {
		cut--
	}
	if cut == 0 || (cut == 1 && items[0].Summary) {
		return CompactionPlan{}, ErrNothingToCompact
	}
	firstKept := ""
	if cut < len(items) {
		firstKept = items[cut].EntryID
	}
	return CompactionPlan{
		FirstKeptID:  firstKept,
		TokensBefore: EstimateInputTokens(agent.Request{Messages: messages}),
		messages:     messages, cut: cut,
	}, nil
}

// BuildCompaction checkpoints the planned boundary before streaming and returns
// the entry to append. The caller supplies streaming, owns the commit, and
// assigns the entry's identity, time, and parent.
func BuildCompaction(ctx context.Context, plan CompactionPlan, model string, stream func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error), checkpoint func(context.Context, string) error) (Entry, error) {
	if plan.cut == 0 {
		return Entry{}, ErrNothingToCompact
	}
	if checkpoint != nil {
		if err := checkpoint(ctx, plan.FirstKeptID); err != nil {
			return Entry{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	var usage []agent.ModelUsage
	summary, reply, err := summarize(ctx, stream, model, plan.messages[:plan.cut], &usage)
	if err != nil {
		return Entry{}, err
	}
	return compactionEntry(summary, plan.FirstKeptID, reply.StopReason, usage), nil
}

func compactionEntry(summary, firstKept, stopReason string, usage []agent.ModelUsage) Entry {
	var total agent.Usage
	for _, call := range usage {
		total.Add(call.Tokens)
	}
	return Entry{
		Type: EntryCompaction, Compaction: &Compaction{Summary: summary, FirstKeptID: firstKept},
		StopReason: stopReason, Usage: &total, ModelUsage: usage,
	}
}

// Message renders the stored summary for model context.
func (c Compaction) Message() agent.Message {
	return textMessage("user", "Summary of earlier conversation:\n"+c.Summary)
}

func summarize(ctx context.Context, stream func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error), model string, messages []agent.Message, usage *[]agent.ModelUsage) (string, agent.Reply, error) {
	content, reply, err := summarizeOnce(ctx, stream, model, messages, usage)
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
	first, _, err := summarize(ctx, stream, model, messages[:middle], usage)
	if err != nil {
		return "", agent.Reply{}, err
	}
	second, _, err := summarize(ctx, stream, model, messages[middle:], usage)
	if err != nil {
		return "", agent.Reply{}, err
	}
	return summarizeOnce(ctx, stream, model, []agent.Message{
		textMessage("user", first), textMessage("user", second),
	}, usage)
}

func compactionSummaryRequest(model string, messages []agent.Message, instructions string) agent.Request {
	prompt := "Summarize the conversation above for a later turn. Preserve the user's goals, decisions, constraints, important tool results, and pending work. Keep the summary concise."
	if instructions = strings.TrimSpace(instructions); instructions != "" {
		prompt += "\n\nAdditional instructions: " + instructions
	}
	prefix := append(messages[:len(messages):len(messages)], textMessage("user", prompt))
	return agent.Request{Model: model, System: "You summarize conversation history for continuity.", Messages: prefix}
}

func summarizeOnce(ctx context.Context, stream func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error), model string, messages []agent.Message, usage *[]agent.ModelUsage) (string, agent.Reply, error) {
	request := compactionSummaryRequest(model, messages, compactionInstructions(ctx))
	reply, err := stream(ctx, request, func(agent.Block) error { return ctx.Err() })
	if err == nil || reply.Usage != (agent.Usage{}) || reply.CostUSD != nil {
		*usage = append(*usage, reply.AccountedUsage(model))
	}
	if ctx.Err() != nil {
		return "", agent.Reply{}, ctx.Err()
	}
	if err != nil {
		return "", reply, fmt.Errorf("summarize session: %w", err)
	}
	if ContextOverflowReason(reply.StopReason) {
		return "", reply, fmt.Errorf("summarize session: %w", ErrContextOverflow)
	}
	if FailedReply(reply.StopReason) || TruncatedReply(reply.StopReason) {
		return "", reply, fmt.Errorf("summary stopped with reason %q", reply.StopReason)
	}
	content := strings.TrimSpace(messageText(agent.Message{Content: reply.Content}))
	if content == "" {
		return "", reply, errors.New("model returned an empty compaction summary")
	}
	return content, reply, nil
}
