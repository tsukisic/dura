package transcript

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/agent"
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

// ForkEntry selects the parent of a new branch. The engine assigns identity and time.
func ForkEntry(parentID string) Entry {
	return Entry{Type: EntryBranch, ParentID: parentID}
}

// NavigationPlan holds the branch to append, optional editor text, and the
// conversation to summarize. An empty Branch.Type means the target is current.
type NavigationPlan struct {
	Branch       Entry
	Draft        string
	Conversation string
	fromID       string
}

// PlanNavigation resolves the target and the portion of the active branch
// left behind. A user or custom target becomes an editable draft.
func (h *Tree) PlanNavigation(targetID string, options TreeOptions) (NavigationPlan, error) {
	head := h.Head()
	if targetID == head {
		return NavigationPlan{}, nil
	}
	plan := NavigationPlan{Branch: ForkEntry(targetID), fromID: head}
	if targetID != "" {
		pos, ok := h.byID[targetID]
		if !ok {
			return NavigationPlan{}, fmt.Errorf("unknown session entry %q", targetID)
		}
		target := h.entries[pos]
		if target.Message != nil && (target.Message.Role == "user" || target.Message.Role == "custom") {
			plan.Branch.ParentID = target.ParentID
			if target.Model != BranchModel(h.entries, target.ParentID) {
				plan.Branch.Model = target.Model
			}
			plan.Draft = messageText(*target.Message)
		}
	}
	if options.Summarize {
		plan.Conversation = branchConversation(h.leavingBranch(head, targetID))
	}
	return plan, nil
}

func (h *Tree) leavingBranch(head, target string) []Entry {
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

// BranchSummaryRequest builds a tool-free request for the selected branch.
func BranchSummaryRequest(model, conversation, instructions string) agent.Request {
	prompt := "Summarize the conversation branch for continuity. Use sections for the goal, constraints, progress, key decisions, and next steps. Preserve important paths, names, and errors."
	if instructions = strings.TrimSpace(instructions); instructions != "" {
		prompt += "\n\nAdditional focus: " + instructions
	}
	return agent.Request{
		Model: model, System: "You summarize conversation history for continuity.",
		Messages: []agent.Message{textMessage("user", "<conversation>\n"+conversation+"</conversation>\n\n"+prompt)},
	}
}

// SummaryEntry validates the reply and builds the branch entry to append.
func (plan NavigationPlan) SummaryEntry(model string, reply agent.Reply) (Entry, error) {
	switch reply.StopReason {
	case "aborted", "cancelled", "canceled":
		return Entry{}, context.Canceled
	}
	if FailedReply(reply.StopReason) || TruncatedReply(reply.StopReason) || ContextOverflowReason(reply.StopReason) {
		return Entry{}, fmt.Errorf("branch summary stopped with reason %q", reply.StopReason)
	}
	for _, block := range reply.Content {
		if block.Type == "tool_call" {
			return Entry{}, errors.New("branch summarization attempted a tool call")
		}
	}
	summary := strings.TrimSpace(messageText(agent.Message{Content: reply.Content}))
	if summary == "" {
		return Entry{}, errors.New("model returned an empty branch summary")
	}
	branch := plan.Branch
	branch.Type = EntryBranchSummary
	branch.BranchSummary = &BranchSummary{
		Summary: "The user explored a different conversation branch before returning here.\nSummary of that exploration:\n\n" + summary,
		FromID:  plan.fromID,
	}
	branch.StopReason, branch.Usage = reply.StopReason, &reply.Usage
	branch.ModelUsage = []agent.ModelUsage{reply.AccountedUsage(model)}
	return branch, nil
}
