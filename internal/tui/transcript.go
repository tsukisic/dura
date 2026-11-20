package tui

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/sdk"
)

type transcript struct {
	rows             []transcriptRow
	seen             map[string]bool
	toolCalls        map[string]transcriptToolCall
	tools            map[string]*toolRun
	assistant        *agent.Message
	assistantVersion uint64
}

type transcriptRow struct {
	id             string
	scope          string
	extensionEntry *sdk.UITranscriptEntry
	message        agent.Message
	title          string
	tool           *toolRun
	groupedCalls   []*toolRun
}

type toolRun struct {
	id, entryID string
	name        string
	output      string
	message     *agent.Message
	status      string
	err         string
	version     uint64
	started     bool
	arguments   json.RawMessage
	args        toolArguments
	preview     codingtools.ToolPreview
	hasPreview  bool
	callIndex   int
	startedAt   time.Time
	elapsed     time.Duration
}

type transcriptToolCall struct {
	block agent.Block
	run   *toolRun
}

func newTranscript() transcript {
	return transcript{
		seen: make(map[string]bool), toolCalls: make(map[string]transcriptToolCall), tools: make(map[string]*toolRun),
	}
}

func (t *transcript) startAssistant(message agent.Message) {
	t.interruptAssistant()
	message.Content = slices.Clone(message.Content)
	t.assistant = &message
	t.assistantVersion++
}

func (t *transcript) delta(block agent.Block) {
	if t.assistant == nil {
		t.startAssistant(agent.Message{Role: "assistant"})
	}
	blocks := t.assistant.Content
	t.assistantVersion++
	if len(blocks) > 0 && (block.Type == "text" || block.Type == "thinking") {
		last := &blocks[len(blocks)-1]
		if last.Type == block.Type && last.ID == block.ID {
			last.Text += block.Text
			return
		}
	}
	t.assistant.Content = append(blocks, block)
}

func (t *transcript) interruptAssistant() {
	if t.assistant != nil && len(t.assistant.Content) > 0 {
		t.appendMessage("", *t.assistant, "Assistant (partial)")
	}
	t.assistant = nil
}

func (t *transcript) interruptTools() {
	for _, tool := range t.tools {
		if tool.status == "Running" {
			tool.status = "Interrupted"
			tool.version++
		}
	}
	clear(t.tools)
}

func (t *transcript) complete(id string, message agent.Message) bool {
	return t.completeWithPreview(id, message, nil)
}

func (t *transcript) completeWithPreview(id string, message agent.Message, preview json.RawMessage) bool {
	if id != "" && t.seen[id] {
		return false
	}
	if message.Role == "assistant" {
		t.assistant = nil
	}
	if message.Role == "tool" && message.ToolCallID != "" {
		tool := t.getTool(message.ToolCallID, "")
		tool.entryID = id
		tool.setResult(&message, "", preview)
		t.markSeen(id)
		return true
	}
	return t.appendMessage(id, message, "")
}

func (t *transcript) markSeen(id string) {
	if id != "" {
		t.seen[id] = true
	}
}

func (t *transcript) appendMessage(id string, message agent.Message, title string) bool {
	if id != "" && t.seen[id] {
		return false
	}
	t.markSeen(id)
	index := len(t.rows)
	t.rows = append(t.rows, transcriptRow{id: id, message: message, title: title})
	for blockIndex, block := range message.Content {
		if block.Type == "tool_call" && block.ID != "" {
			t.toolCalls[block.ID] = transcriptToolCall{block: block}
			delete(t.tools, block.ID)
			tool := t.getTool(block.ID, block.Name)
			tool.callIndex = blockIndex
			t.rows[index].groupedCalls = append(t.rows[index].groupedCalls, tool)
		}
	}
	return true
}

func (t *transcript) getTool(id, name string) *toolRun {
	tool := t.tools[id]
	if tool == nil {
		call := t.toolCalls[id]
		tool = &toolRun{id: id, name: call.block.Name, status: "Running"}
		tool.setArguments(call.block.Arguments)
		call.run = tool
		t.toolCalls[id] = call
		t.tools[id] = tool
		t.rows = append(t.rows, transcriptRow{tool: tool})
	}
	if name != "" {
		tool.name = name
	}
	return tool
}

func (t *transcript) toolEvent(ev agent.Event) {
	if ev.EntryID != "" && t.seen[ev.EntryID] {
		return
	}
	id := ev.ToolCallID
	if id == "" && ev.Message != nil {
		id = ev.Message.ToolCallID
	}
	if id == "" && ev.Block != nil {
		id = ev.Block.ID
	}
	tool := t.getTool(id, ev.ToolName)
	switch ev.Type {
	case agent.EventToolExecutionStart:
		tool.started = true
		tool.startedAt = time.Now()
		tool.version++
		if ev.Block != nil {
			t.toolCalls[id] = transcriptToolCall{block: *ev.Block, run: tool}
			tool.setArguments(ev.Block.Arguments)
		}
		if ev.Block != nil && tool.name == "" {
			tool.name = ev.Block.Name
		}
	case agent.EventToolExecutionDelta:
		tool.started = true
		tool.version++
		tool.output += ev.Output
	case agent.EventToolExecutionEnd:
		if ev.Output != "" {
			tool.output = ev.Output
		}
		tool.entryID = ev.EntryID
		tool.setResult(ev.Message, ev.Error, ev.ToolPreview)
		if ev.Message != nil {
			t.markSeen(ev.EntryID)
		}
	}
}

func (t *toolRun) setResult(message *agent.Message, err string, preview json.RawMessage) {
	t.started = true
	t.version++
	if message != nil {
		t.message = message
		t.preview, t.hasPreview = codingtools.DecodeToolPreview(preview, t.name)
	}
	if err != "" {
		t.err = err
	}
	t.status = "Done"
	if !t.startedAt.IsZero() {
		t.elapsed = time.Since(t.startedAt)
		t.startedAt = time.Time{}
	}
	if t.err != "" || (t.message != nil && t.message.IsError) {
		t.status = "Failed"
	}
}

func (t *toolRun) setArguments(raw json.RawMessage) {
	t.arguments = raw
	t.args = toolArguments{}
	_ = json.Unmarshal(raw, &t.args)
}

func (t *transcript) lastAssistant() string {
	for i := len(t.rows) - 1; i >= 0; i-- {
		if msg := t.rows[i].message; msg.Role == "assistant" {
			if text := textOf(msg); strings.TrimSpace(text) != "" {
				return text
			}
		}
	}
	return ""
}

func textOf(message agent.Message) string {
	var text strings.Builder
	for _, block := range message.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return text.String()
}

func copyText(message agent.Message) string {
	var blocks []string
	for _, block := range message.Content {
		switch block.Type {
		case "tool_call":
			blocks = append(blocks, block.Name+" "+string(block.Arguments))
		case "image":
			blocks = append(blocks, imageLabel(block.MIMEType))
		default:
			if block.Text != "" {
				blocks = append(blocks, block.Text)
			}
		}
	}
	return strings.Join(blocks, "\n")
}

func imageLabel(mime string) string {
	if mime == "" {
		return "[Image]"
	}
	return "[Image: " + mime + "]"
}

func safeText(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.ReplaceAll(text, "\t", "    ")
	return strings.Map(func(r rune) rune {
		if r != '\n' && unicode.IsControl(r) {
			return -1
		}
		return r
	}, ansi.Strip(text))
}
