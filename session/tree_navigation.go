package session

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// BranchSummary records what was explored between the old head and the
// common ancestor. FromID references the old head, which may be in another
// branch or absent from a forked transcript.
type BranchSummary struct {
	Summary string `json:"summary"`
	FromID  string `json:"fromId"`
}

func (s BranchSummary) Message() agent.Message {
	return textMessage("user", s.Summary)
}

type TreeOptions struct {
	Summarize    bool
	Instructions string
}

// NavigateTree switches to targetID. A user or custom message is returned as
// editor text and its parent becomes the base of the new branch.
func (s *Session) NavigateTree(ctx context.Context, targetID string, options TreeOptions) (draft string, err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return "", err
	}
	var event agent.Event
	defer func() { s.finish(op, event, err) }()

	s.mu.Lock()
	head := s.history.head()
	s.mu.Unlock()
	if targetID == head {
		return "", nil
	}
	event.Type = agent.EventBranchChanged
	target := Entry{ID: targetID}
	if targetID != "" {
		pos, ok := s.history.byID[targetID]
		if !ok {
			return "", fmt.Errorf("unknown session entry %q", targetID)
		}
		target = s.history.entries[pos]
	}
	branch := Entry{Type: EntryBranch, ParentID: targetID}
	if target.Message != nil && (target.Message.Role == "user" || target.Message.Role == "custom") {
		branch.ParentID = target.ParentID
		if target.Model != BranchModel(s.history.entries, target.ParentID) {
			branch.Model = target.Model
		}
		draft = messageText(*target.Message)
	}
	if options.Summarize {
		leaving := s.history.leavingBranch(head, targetID)
		if text := branchConversation(leaving); text != "" {
			provider, model := s.acquireProvider()
			defer s.releaseRequest()
			summary, reply, err := s.summarizeBranch(op.ctx, provider, model, text, options.Instructions)
			if err != nil {
				return "", err
			}
			branch.Type = EntryBranchSummary
			branch.BranchSummary = &BranchSummary{Summary: summary, FromID: head}
			branch.StopReason, branch.Usage = reply.StopReason, &reply.Usage
			branch.ModelUsage = []agent.ModelUsage{reply.AccountedUsage(model)}
		}
	}
	event.EntryID, err = s.append(op.ctx, branch)
	if err != nil {
		return "", err
	}
	return draft, nil
}

func (h *history) leavingBranch(head, target string) []Entry {
	oldPath, targetPath := h.branch(head), h.branch(target)
	common := 0
	for common < len(oldPath) && common < len(targetPath) && oldPath[common].ID == targetPath[common].ID {
		common++
	}
	return oldPath[common:]
}

func branchConversation(entries []Entry) string {
	var out strings.Builder
	for _, entry := range entries {
		switch entry.Type {
		case EntryMessage:
			if message, included := ProjectMessage(*entry.Message); included && message.Role != "tool" {
				writeBranchMessage(&out, message)
			}
		case EntryCompaction:
			fmt.Fprintf(&out, "Compaction summary: %s\n\n", entry.Compaction.Summary)
		case EntryBranchSummary:
			fmt.Fprintf(&out, "Branch summary: %s\n\n", entry.BranchSummary.Summary)
		case EntryBranch:
			if entry.Context != nil {
				for _, item := range entry.Context.Messages {
					if item.EntryID == entry.ID && item.Message.Role != "tool" {
						writeBranchMessage(&out, item.Message)
					}
				}
			}
		}
	}
	return out.String()
}

func writeBranchMessage(out *strings.Builder, message agent.Message) {
	var content strings.Builder
	for _, block := range message.Content {
		switch block.Type {
		case "text":
			content.WriteString(block.Text)
		case "tool_call":
			fmt.Fprintf(&content, "\nTool call: %s %s\n", block.Name, block.Arguments)
		case "image":
			content.WriteString("\n[image]\n")
		}
	}
	if content.Len() > 0 {
		fmt.Fprintf(out, "%s: %s\n\n", message.Role, content.String())
	}
}

func messageText(message agent.Message) string {
	var text strings.Builder
	for _, block := range message.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return text.String()
}

func (s *Session) summarizeBranch(ctx context.Context, provider agent.Provider, model, conversation, instructions string) (string, agent.Reply, error) {
	prompt := "Summarize the conversation branch for continuity. Use sections for the goal, constraints, progress, key decisions, and next steps. Preserve important paths, names, and errors."
	if instructions = strings.TrimSpace(instructions); instructions != "" {
		prompt += "\n\nAdditional focus: " + instructions
	}
	request := agent.Request{
		Model: model, System: "You summarize conversation history for continuity.",
		Messages: []agent.Message{textMessage("user", "<conversation>\n"+conversation+"</conversation>\n\n"+prompt)},
	}
	var deferred deferredRequest
	reply, err := s.controls.streamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		return deferred.stream(ctx, provider, request, emit, s.emit)
	}, func(agent.Block) error { return ctx.Err() }, retryEvents{emit: s.emit, summaryReason: "branchSummary"})
	if ctx.Err() != nil {
		deferred.cancel(ctx)
		return "", reply, ctx.Err()
	}
	if err != nil {
		deferred.cancel(ctx)
		return "", reply, fmt.Errorf("summarize branch: %w", err)
	}
	switch reply.StopReason {
	case "aborted", "cancelled", "canceled":
		return "", reply, context.Canceled
	}
	if failedReply(reply.StopReason) || truncated(reply.StopReason) || ContextOverflowReason(reply.StopReason) {
		return "", reply, fmt.Errorf("branch summary stopped with reason %q", reply.StopReason)
	}
	for _, block := range reply.Content {
		if block.Type == "tool_call" {
			return "", reply, errors.New("branch summarization attempted a tool call")
		}
	}
	summary := strings.TrimSpace(messageText(agent.Message{Content: reply.Content}))
	if summary == "" {
		return "", reply, errors.New("model returned an empty branch summary")
	}
	return "The user explored a different conversation branch before returning here.\nSummary of that exploration:\n\n" + summary, reply, nil
}
