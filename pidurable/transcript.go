package pidurable

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

const summaryPrefix = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n"
const summarySuffix = "\n</summary>"

type sourceEntry struct {
	HistoricalEntry
	model []sourceMessage
	edits []sourceEdit
}

type sourceEdit struct {
	Target   int64
	Action   string
	Messages []sourceMessage
}

type sourceMessage struct {
	Role       string
	Content    json.RawMessage
	Sections   json.RawMessage
	Timestamp  *int64
	ToolCallID string
	IsError    bool
	StopReason string
	Usage      *agent.Usage
}

type sourceBlock struct {
	Type              string
	Text              string
	Thinking          string
	ID                string
	Name              string
	Arguments         json.RawMessage
	MIMEType          string
	Data              string
	TextSignature     string
	ThinkingSignature string
	ThoughtSignature  string
	Redacted          bool
}

type transcript struct {
	nodes []session.Entry
	tail  map[string]string // source entry -> last native node of its contribution
}

func readEntries(ctx context.Context, tx *sql.Tx, conversationID string) ([]*sourceEntry, error) {
	query := `SELECT id, head, commit_seq, record FROM ` + sourceTable(ctx, "entries") + ` WHERE conversation_id = ? ORDER BY id`
	rows, err := tx.QueryContext(ctx, query, conversationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []*sourceEntry
	for rows.Next() {
		entry := &sourceEntry{}
		var id int64
		var head sql.NullInt64
		var raw []byte
		if err := rows.Scan(&id, &head, &entry.Commit, &raw); err != nil {
			return nil, err
		}
		entry.Record = json.RawMessage(raw)
		entry.ID = strconv.FormatInt(id, 10)
		entry.Head = nullableID(head)
		entry.ConversationID = conversationID
		var decoded struct {
			Kind  string
			Model []sourceMessage
			Edits []sourceEdit
		}
		if err := json.Unmarshal(entry.Record, &decoded); err != nil {
			return nil, fmt.Errorf("decode entry %s: %w", entry.ID, err)
		}
		entry.Kind, entry.model, entry.edits = decoded.Kind, decoded.Model, decoded.Edits
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func buildTranscript(ctx context.Context, tx *sql.Tx, scope []sourceConversation, history *History) ([]session.Entry, error) {
	var selected session.Entry
	tree := transcript{tail: make(map[string]string)}
	visible := make(map[string][]*sourceEntry, len(scope))
	for _, conversation := range scope {
		own, err := readEntries(ctx, tx, conversation.ID)
		if err != nil {
			return nil, fmt.Errorf("read Pi Durable entries for %s: %w", conversation.ID, err)
		}
		var all []*sourceEntry
		var tip string
		if parent := conversation.Parent; parent != nil {
			inherited := visible[parent.ConversationID]
			cut := slices.IndexFunc(inherited, func(entry *sourceEntry) bool { return entry.ID == parent.At })
			if cut < 0 {
				return nil, fmt.Errorf("Pi Durable fork %s references invisible entry %s in conversation %s", conversation.ID, parent.At, parent.ConversationID)
			}
			all = append(all, inherited[:cut+1]...)
			tip = tree.tail[parent.At]
		}
		for _, entry := range own {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			all = append(all, entry)
			tip, err = tree.append(entry, tip, all)
			if err != nil {
				return nil, fmt.Errorf("project Pi Durable entry %s: %w", entry.ID, err)
			}
			history.Entries = append(history.Entries, entry.HistoricalEntry)
		}
		visible[conversation.ID] = all
		if err := history.readReceipts(ctx, tx, conversation.ID); err != nil {
			return nil, err
		}
		projection, err := tree.context(all)
		if err != nil {
			return nil, fmt.Errorf("project Pi Durable conversation %s: %w", conversation.ID, err)
		}
		head := session.Entry{ID: "pi-conversation/" + conversation.ID, ParentID: tip, Type: session.EntryBranch, Context: projection}
		history.Conversations = append(history.Conversations, HistoricalConversation{
			Conversation: conversation.Conversation, Head: head.ID, Record: conversation.Record,
		})
		if conversation.ID == history.ConversationID {
			selected = head
		} else {
			tree.nodes = append(tree.nodes, head)
		}
	}
	return append(tree.nodes, selected), nil
}

func (tree *transcript) append(entry *sourceEntry, parent string, visible []*sourceEntry) (string, error) {
	id := "pi-entry/" + entry.ID
	if entry.Kind == "pi.compaction" && len(entry.model) == 1 {
		model, err := entry.model[0].native()
		if err != nil {
			return "", err
		}
		if summary := compactionSummary(model); summary != "" {
			entry.NativeIDs = []string{id}
			tree.tail[entry.ID] = id
			projection, err := tree.context(visible)
			if err != nil {
				return "", err
			}
			kept := ""
			if entry.Head != entry.ID {
				kept = tree.tail[entry.Head]
			}
			tree.nodes = append(tree.nodes, session.Entry{
				ID: id, ParentID: parent, Type: session.EntryCompaction, Time: entry.model[0].time(),
				Compaction: &session.Compaction{Summary: summary, FirstKeptID: kept}, Context: projection,
			})
			return id, nil
		}
	}
	last := parent
	for i, model := range entry.model {
		message, err := model.native()
		if err != nil {
			return "", err
		}
		if message == nil {
			continue
		}
		messageID := nativeMessageID(entry.ID, i)
		tree.nodes = append(tree.nodes, session.Entry{
			ID: messageID, ParentID: last, Type: session.EntryMessage, Message: message,
			Time: model.time(), StopReason: model.StopReason, Usage: model.Usage,
		})
		entry.NativeIDs = append(entry.NativeIDs, messageID)
		last = messageID
	}
	if last == parent {
		tree.nodes = append(tree.nodes, session.Entry{ID: id, ParentID: last, Type: session.EntryBranch})
		entry.NativeIDs = append(entry.NativeIDs, id)
		last = id
	}
	tree.tail[entry.ID] = last
	if entry.Head != "" || len(entry.edits) != 0 {
		projection, err := tree.context(visible)
		if err != nil {
			return "", err
		}
		boundary := "pi-context/" + entry.ID
		tree.nodes = append(tree.nodes, session.Entry{ID: boundary, ParentID: last, Type: session.EntryBranch, Context: projection})
		entry.NativeIDs = append(entry.NativeIDs, boundary)
		tree.tail[entry.ID] = boundary
	}
	return tree.tail[entry.ID], nil
}

func compactionSummary(message *agent.Message) string {
	if message == nil {
		return ""
	}
	var summary strings.Builder
	for _, block := range message.Content {
		if block.Type == "text" {
			summary.WriteString(block.Text)
		}
	}
	return strings.TrimSuffix(strings.TrimPrefix(summary.String(), summaryPrefix), summarySuffix)
}

func (model sourceMessage) time() time.Time {
	if model.Timestamp == nil {
		return time.Time{}
	}
	return time.UnixMilli(*model.Timestamp).UTC()
}

func (model sourceMessage) native() (*agent.Message, error) {
	message := &agent.Message{Role: model.Role, ToolCallID: model.ToolCallID, IsError: model.IsError}
	switch model.Role {
	case "toolResult":
		message.Role = "tool"
		message.ToolCallID, _ = splitResponsesCallID(model.ToolCallID)
	case "user", "assistant", "system":
	default:
		return nil, nil
	}
	if len(model.Content) != 0 {
		if model.Content[0] == '"' {
			var text string
			if err := json.Unmarshal(model.Content, &text); err != nil {
				return nil, err
			}
			message.Content = append(message.Content, agent.Block{Type: "text", Text: text})
		} else {
			var blocks []sourceBlock
			if err := json.Unmarshal(model.Content, &blocks); err != nil {
				return nil, err
			}
			for _, block := range blocks {
				switch block.Type {
				case "text":
					message.Content = append(message.Content, agent.Block{Type: "text", Text: block.Text, Signature: block.TextSignature})
				case "thinking":
					thinking := agent.Block{Type: "thinking", Text: block.Thinking, Signature: block.ThinkingSignature}
					if block.Redacted {
						thinking.Data = block.ThinkingSignature
					}
					message.Content = append(message.Content, thinking)
				case "image":
					message.Content = append(message.Content, agent.Block{Type: "image", Data: block.Data, MIMEType: block.MIMEType})
				case "toolCall":
					id, itemID := splitResponsesCallID(block.ID)
					signature := block.ThoughtSignature
					if itemID != "" {
						signature = itemID
					}
					message.Content = append(message.Content, agent.Block{Type: "tool_call", ID: id, Name: block.Name, Arguments: block.Arguments, Signature: signature})
				}
			}
		}
	}
	if model.Role == "system" {
		sections, err := systemSections(model.Sections)
		if err != nil {
			return nil, err
		}
		message.Content = append(message.Content, sections...)
	}
	return message, nil
}

// Pi's OpenAI Responses adapters store both IDs in one string. Go stores the
// call ID and response item ID separately. The archive retains the source ID.
func splitResponsesCallID(id string) (callID, itemID string) {
	callID, itemID, found := strings.Cut(id, "|")
	if found && (strings.HasPrefix(itemID, "fc_") || strings.HasPrefix(itemID, "ctc_")) {
		return callID, itemID
	}
	return id, ""
}
