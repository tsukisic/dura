package acp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// turnStreamer translates agent.Event streams into ACP session/update notifications.
type turnStreamer struct {
	server           *Server
	sessionID        string
	contextWindow    int64
	cwd              string
	emitUserMessages bool
	skipUserMessage  func(agent.Message) bool

	mu              sync.Mutex
	currentMsgID    string
	streamedText    bool
	streamedThought bool
	aborted         bool
	lastStopReason  string
	hasUsage        bool
	totalUsage      agent.Usage
	hasCost         bool
	cumulativeCost  float64
	// Compaction IDs are tracked per foreground/background scope so a background
	// summary cannot overwrite the ID of a foreground /compact.
	foregroundCompactionID string
	backgroundCompactionID string

	toolInfo      map[string]toolCallMeta
	toolOutput    map[string]string
	toolOpened    map[string]bool
	toolLocations map[string][]ToolCallLocation
}

type toolCallMeta struct {
	name     string
	title    string
	kind     string
	rawInput any
}

func newTurnStreamer(server *Server, sessionID string, contextWindow int64, cwd string, sessionCostUSD *float64) *turnStreamer {
	s := &turnStreamer{
		server:        server,
		sessionID:     sessionID,
		contextWindow: contextWindow,
		cwd:           cwd,
		toolInfo:      make(map[string]toolCallMeta),
		toolOutput:    make(map[string]string),
		toolOpened:    make(map[string]bool),
		toolLocations: make(map[string][]ToolCallLocation),
	}
	// A nil session cost means unknown; never report it as zero.
	if sessionCostUSD != nil {
		s.hasCost = true
		s.cumulativeCost = *sessionCostUSD
	}
	return s
}

func newObserverTurnStreamer(server *Server, ms *managedSession) *turnStreamer {
	snapshot := ms.handle.Snapshot()
	ts := newTurnStreamer(server, ms.handle.ID(), snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	ts.emitUserMessages = true
	ts.skipUserMessage = ms.consumeEchoedUserMessage
	return ts
}

func (ts *turnStreamer) sendUpdate(update any) {
	if err := ts.server.sendUpdate(ts.sessionID, update, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		_, _ = fmt.Fprintf(ts.server.stderr, "acp session update: %v\n", err)
	}
}

func (ts *turnStreamer) onEvent(ev agent.Event) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	if ev.Aborted {
		ts.aborted = true
	}

	switch ev.Type {
	case agent.EventMessageStart:
		ts.currentMsgID = newShortID()
		ts.streamedText = false
		ts.streamedThought = false

	case agent.EventMessageDelta:
		if ev.Block == nil {
			return
		}
		if ts.currentMsgID == "" {
			ts.currentMsgID = newShortID()
		}
		switch ev.Block.Type {
		case "text":
			if ev.Block.Text != "" {
				ts.streamedText = true
				_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
					SessionUpdate: "agent_message_chunk",
					MessageID:     ts.currentMsgID,
					Content:       ContentBlock{Type: "text", Text: ev.Block.Text},
				}, nil)
			}
		case "thinking":
			if ev.Block.Text != "" {
				ts.streamedThought = true
				_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
					SessionUpdate: "agent_thought_chunk",
					MessageID:     ts.currentMsgID,
					Content:       ContentBlock{Type: "text", Text: ev.Block.Text},
				}, nil)
			}
		}

	case agent.EventMessageEnd:
		if ev.Message == nil {
			return
		}
		if ev.Message.Role == "user" {
			if !ts.emitUserMessages {
				return
			}
			if ts.skipUserMessage != nil && ts.skipUserMessage(*ev.Message) {
				return
			}
			msgID := ev.EntryID
			if msgID == "" {
				msgID = ts.currentMsgID
			}
			if msgID == "" {
				msgID = newShortID()
			}
			for _, block := range ev.Message.Content {
				if cb, ok := agentBlockToContentBlock(block); ok {
					ts.sendUpdate(MessageChunkUpdate{
						SessionUpdate: "user_message_chunk",
						MessageID:     msgID,
						Content:       cb,
					})
				}
			}
			return
		}
		if ev.Message.Role != "assistant" {
			return
		}
		if ts.currentMsgID == "" {
			ts.currentMsgID = newShortID()
		}
		for _, block := range ev.Message.Content {
			switch block.Type {
			case "text":
				if !ts.streamedText && block.Text != "" {
					_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     ts.currentMsgID,
						Content:       ContentBlock{Type: "text", Text: block.Text},
					}, nil)
				}
			case "thinking":
				if !ts.streamedThought && block.Text != "" {
					_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
						SessionUpdate: "agent_thought_chunk",
						MessageID:     ts.currentMsgID,
						Content:       ContentBlock{Type: "text", Text: block.Text},
					}, nil)
				}
			case "tool_call":
				meta := buildToolCallMeta(block.Name, block.Arguments)
				ts.toolInfo[block.ID] = meta
			}
		}

	case agent.EventCompactionStart:
		id := newCompactionID()
		ts.setCompactionID(ev.Background, id)
		_ = ts.server.sendUpdate(ts.sessionID, CompactionUpdateNotification{
			SessionUpdate: "compaction_update",
			CompactionID:  id,
			Status:        "in_progress",
		}, nil)

	case agent.EventCompactionEnd:
		id := ts.takeCompactionID(ev.Background)
		if id == "" {
			id = newCompactionID()
		}
		notification := CompactionUpdateNotification{
			SessionUpdate: "compaction_update",
			CompactionID:  id,
			Status:        "completed",
			Error:         ev.Error,
		}
		switch {
		case ev.Aborted:
			notification.Status = "cancelled"
		case ev.Error != "" && strings.Contains(ev.Error, transcript.ErrNothingToCompact.Error()):
			// A no-op compaction is not a failure; nothing was compacted.
			notification.Status = "cancelled"
		case ev.Error != "":
			notification.Status = "failed"
		}
		if ev.Message != nil {
			for _, block := range ev.Message.Content {
				if block.Type == "text" && block.Text != "" {
					notification.Summary = append(notification.Summary, ContentBlock{Type: "text", Text: block.Text})
				}
			}
		}
		_ = ts.server.sendUpdate(ts.sessionID, notification, nil)

	case agent.EventToolExecutionStart:
		id := ev.ToolCallID
		if id == "" {
			return
		}
		meta, ok := ts.toolInfo[id]
		if !ok {
			meta = buildToolCallMeta(ev.ToolName, nil)
			ts.toolInfo[id] = meta
		}
		if meta.name == "" {
			meta.name = ev.ToolName
		}
		if meta.title == "" {
			meta.title = ev.ToolName
		}
		if ts.toolOpened[id] {
			// The call was already announced (for example as a pending approval),
			// so this is a state change and never a second tool_call.
			_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
				SessionUpdate: "tool_call_update",
				ToolCallID:    id,
				Status:        "in_progress",
			}, nil)
			return
		}
		ts.toolOpened[id] = true
		locations := toolCallLocations(ts.cwd, meta.rawInput)
		if len(locations) > 0 {
			ts.toolLocations[id] = locations
		}
		_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, locations, "in_progress"), nil)

	case agent.EventToolExecutionDelta:
		id := ev.ToolCallID
		if id == "" || ev.Output == "" {
			return
		}
		const maxStreamedToolChars = 64 * 1024
		acc := ts.toolOutput[id] + ev.Output
		if len(acc) > maxStreamedToolChars {
			acc = acc[len(acc)-maxStreamedToolChars:]
		}
		ts.toolOutput[id] = acc
		if !ts.toolOpened[id] {
			meta := ts.toolInfo[id]
			if meta.name == "" {
				meta = buildToolCallMeta(ev.ToolName, nil)
			}
			ts.toolOpened[id] = true
			_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, nil, "in_progress"), nil)
		}
		_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
			SessionUpdate: "tool_call_update",
			ToolCallID:    id,
			Status:        "in_progress",
			Content: []ToolCallContent{{
				Type:    "content",
				Content: &ContentBlock{Type: "text", Text: acc},
			}},
		}, nil)

	case agent.EventToolExecutionEnd:
		id := ev.ToolCallID
		if id == "" {
			return
		}
		if !ts.toolOpened[id] {
			meta := ts.toolInfo[id]
			if meta.name == "" {
				meta = buildToolCallMeta(ev.ToolName, nil)
			}
			ts.toolOpened[id] = true
			_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, nil, "in_progress"), nil)
		}
		status := "completed"
		if ev.Error != "" || (ev.Message != nil && ev.Message.IsError) {
			status = "failed"
		}
		outputText := extractToolResultText(ev)
		var content []ToolCallContent
		if outputText != "" {
			content = []ToolCallContent{{
				Type:    "content",
				Content: &ContentBlock{Type: "text", Text: outputText},
			}}
		}
		locations := ts.toolLocations[id]
		var previewPath string
		preview, hasPreview := decodeToolPreview(ev)
		if hasPreview {
			if resolved := resolveToolLocation(ts.cwd, preview.Path, preview.StartLine); len(resolved) > 0 {
				locations = resolved
				previewPath = resolved[0].Path
			} else if absPath := resolveToolPath(ts.cwd, preview.Path); absPath != "" {
				// Keep the diff anchored even when the preview has no line number.
				previewPath = absPath
			}
			mutating := preview.Name == "edit"
			if status == "completed" && mutating && previewPath != "" && preview.NewText != nil {
				content = append(content, ToolCallContent{
					Type:    "diff",
					Path:    previewPath,
					OldText: preview.OldText,
					NewText: preview.NewText,
				})
			}
		}
		var rawOutput any
		if outputText != "" {
			rawOutput = map[string]any{"output": outputText, "isError": status == "failed"}
		}
		_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
			SessionUpdate: "tool_call_update",
			ToolCallID:    id,
			Status:        status,
			Content:       content,
			Locations:     locations,
			RawOutput:     rawOutput,
		}, nil)
		if status == "completed" && hasPreview && preview.Name == planToolName && preview.Plan != nil {
			ts.sendPlan(*preview.Plan)
		}

	case agent.EventTurnEnd:
		if ev.StopReason != "" {
			ts.lastStopReason = ev.StopReason
		}
		if ev.CostUSD != nil {
			ts.hasCost = true
			ts.cumulativeCost += *ev.CostUSD
		}
		if ev.Usage != nil {
			ts.hasUsage = true
			ts.totalUsage.Input += maxInt64(0, ev.Usage.Input)
			ts.totalUsage.Output += maxInt64(0, ev.Usage.Output)
			ts.totalUsage.CacheRead += maxInt64(0, ev.Usage.CacheRead)
			ts.totalUsage.CacheWrite += maxInt64(0, ev.Usage.CacheWrite)
		}
		// A usage_update with zeroed used/size would mislead clients into showing
		// an empty context window, so it is only emitted when both the window and
		// turn usage are known.
		if ts.contextWindow > 0 && ev.Usage != nil {
			used := maxInt64(0, ev.Usage.Input+ev.Usage.CacheRead+ev.Usage.CacheWrite)
			notification := UsageUpdateNotification{
				SessionUpdate: "usage_update",
				Used:          used,
				Size:          ts.contextWindow,
			}
			if ts.hasCost {
				notification.Cost = &UsageCost{Amount: ts.cumulativeCost, Currency: "USD"}
			}
			_ = ts.server.sendUpdate(ts.sessionID, notification, nil)
		}
	}
}

// toolCallOpenUpdate builds the first notification a client receives about a
// tool call. ACP v2 never opens a call with "tool_call": every tool frame is an
// update keyed by toolCallId, so a client cannot double-insert the same call.
// Callers must hold ts.mu.
func (ts *turnStreamer) toolCallOpenUpdate(toolCallID string, meta toolCallMeta, locations []ToolCallLocation, status string) ToolCallUpdateNotification {
	update := ToolCallUpdateNotification{
		SessionUpdate: "tool_call",
		ToolCallID:    toolCallID,
		Title:         meta.title,
		Name:          meta.name,
		Kind:          meta.kind,
		Status:        status,
		Locations:     locations,
		RawInput:      meta.rawInput,
	}
	if ts.server.protocolV2() {
		update.SessionUpdate = "tool_call_update"
	}
	return update
}

// announceToolCallPending makes sure the client already knows the tool call a
// permission request is about to reference. The returned metadata is what the
// permission payload advertises. Callers must not hold ts.mu.
func (ts *turnStreamer) announceToolCallPending(toolCallID, toolName string, rawInput json.RawMessage) (title, kind string, locations []ToolCallLocation, parsed any) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	meta := buildToolCallMeta(toolName, rawInput)
	ts.toolInfo[toolCallID] = meta
	locations = toolCallLocations(ts.cwd, meta.rawInput)
	if toolCallID != "" {
		ts.toolLocations[toolCallID] = locations
		update := ts.toolCallOpenUpdate(toolCallID, meta, locations, "pending")
		if ts.toolOpened[toolCallID] {
			update.SessionUpdate = "tool_call_update"
		}
		ts.toolOpened[toolCallID] = true
		_ = ts.server.sendUpdate(ts.sessionID, update, nil)
	}
	return meta.title, meta.kind, locations, meta.rawInput
}

// sendPlan reports a plan preview. Callers must hold ts.mu (it is emitted from
// onEvent) so plan updates stay ordered with tool_call updates.
func (ts *turnStreamer) sendPlan(plan sdk.PlanPreview) {
	entries := make([]PlanEntry, 0, len(plan.Entries))
	for _, entry := range plan.Entries {
		entries = append(entries, PlanEntry{Content: entry.Content, Priority: entry.Priority, Status: entry.Status})
	}
	if ts.server.protocolV2() {
		if plan.Clear || len(entries) == 0 {
			_ = ts.server.sendUpdate(ts.sessionID, PlanRemovedNotification{
				SessionUpdate: "plan_removed",
				PlanID:        defaultPlanID,
			}, nil)
			return
		}
		_ = ts.server.sendUpdate(ts.sessionID, PlanUpdateNotification{
			SessionUpdate: "plan_update",
			Plan: PlanItems{
				Type:    "items",
				PlanID:  defaultPlanID,
				Entries: entries,
			},
		}, nil)
		return
	}
	_ = ts.server.sendUpdate(ts.sessionID, PlanNotification{
		SessionUpdate: "plan",
		Entries:       entries,
	}, nil)
}

func (ts *turnStreamer) setCompactionID(background bool, id string) {
	if background {
		ts.backgroundCompactionID = id
		return
	}
	ts.foregroundCompactionID = id
}

func (ts *turnStreamer) takeCompactionID(background bool) string {
	if background {
		id := ts.backgroundCompactionID
		ts.backgroundCompactionID = ""
		return id
	}
	id := ts.foregroundCompactionID
	ts.foregroundCompactionID = ""
	return id
}

func (ts *turnStreamer) wasAborted() bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.aborted
}

func (ts *turnStreamer) stopReason() string {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return normalizeStopReason(ts.lastStopReason)
}

func normalizeStopReason(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "max_tokens", "length":
		return "max_tokens"
	case "refusal", "content_filter":
		return "refusal"
	default:
		return "end_turn"
	}
}

func observedTurnOutcome(ev agent.Event, ts *turnStreamer) (string, *Usage, *RPCError) {
	var (
		usage      *Usage
		aborted    = ev.Aborted
		stopReason = "end_turn"
	)
	if ts != nil {
		usage = ts.usage()
		aborted = aborted || ts.wasAborted()
		stopReason = ts.stopReason()
	}
	switch {
	case aborted || ev.Error == context.Canceled.Error() || strings.Contains(ev.Error, context.Canceled.Error()):
		return "cancelled", usage, nil
	case ev.Error != "" && strings.Contains(ev.Error, sdk.ErrSessionParked.Error()):
		return "parked", usage, nil
	case ev.Error != "":
		return "error", usage, &RPCError{Code: ErrCodeInternalError, Message: ev.Error}
	default:
		if ev.StopReason != "" {
			return normalizeStopReason(ev.StopReason), usage, nil
		}
		return stopReason, usage, nil
	}
}

func (ts *turnStreamer) usage() *Usage {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.hasUsage {
		return nil
	}
	u := &Usage{
		InputTokens:  ts.totalUsage.Input,
		OutputTokens: ts.totalUsage.Output,
		TotalTokens:  ts.totalUsage.Input + ts.totalUsage.Output + ts.totalUsage.CacheRead + ts.totalUsage.CacheWrite,
	}
	if ts.totalUsage.CacheRead > 0 {
		v := ts.totalUsage.CacheRead
		u.CachedReadTokens = &v
	}
	if ts.totalUsage.CacheWrite > 0 {
		v := ts.totalUsage.CacheWrite
		u.CachedWriteTokens = &v
	}
	return u
}

// decodeToolPreview reads the presentation preview attached to a tool end event.
func decodeToolPreview(ev agent.Event) (sdk.ToolPreview, bool) {
	if len(ev.ToolPreview) == 0 {
		return sdk.ToolPreview{}, false
	}
	if preview, ok := sdk.DecodeToolPreview(ev.ToolPreview, ev.ToolName); ok {
		return preview, true
	}
	return sdk.ToolPreview{}, false
}

// toolCallLocations extracts a file path and 1-based line from raw tool input.
func toolCallLocations(cwd string, rawInput any) []ToolCallLocation {
	args, ok := rawInput.(map[string]any)
	if !ok {
		return nil
	}
	rawPath := firstStringArg(args, "path", "file_path")
	if rawPath == "" {
		return nil
	}
	return resolveToolLocation(cwd, rawPath, firstLineArg(args, "offset", "startLine", "start_line", "line"))
}

func firstStringArg(args map[string]any, keys ...string) string {
	for _, key := range keys {
		if value, ok := args[key].(string); ok && strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func firstLineArg(args map[string]any, keys ...string) int {
	for _, key := range keys {
		switch value := args[key].(type) {
		case float64:
			if line := int(value); line > 0 {
				return line
			}
		case json.Number:
			if line, err := value.Int64(); err == nil && line > 0 {
				return int(line)
			}
		}
	}
	return 0
}

// resolveToolLocation turns a tool path into one ACP location relative to cwd.
func resolveToolLocation(cwd, rawPath string, line int) []ToolCallLocation {
	path := resolveToolPath(cwd, rawPath)
	if path == "" {
		return nil
	}
	location := ToolCallLocation{Path: path}
	if line > 0 {
		value := line
		location.Line = &value
	}
	return []ToolCallLocation{location}
}

func resolveToolPath(cwd, rawPath string) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return ""
	}
	path := filepath.Clean(trimmed)
	if !filepath.IsAbs(path) && strings.TrimSpace(cwd) != "" {
		path = filepath.Join(cwd, path)
	}
	return path
}

func newCompactionID() string {
	return "cmp_" + strings.TrimPrefix(newShortID(), "msg_")
}

func buildToolCallMeta(name string, rawArgs json.RawMessage) toolCallMeta {
	meta := toolCallMeta{
		name:  name,
		title: name,
		kind:  classifyToolKind(name),
	}
	if len(rawArgs) == 0 {
		return meta
	}
	var parsed any
	decoder := json.NewDecoder(bytes.NewReader(rawArgs))
	decoder.UseNumber()
	if json.Valid(rawArgs) && decoder.Decode(&parsed) == nil {
		meta.rawInput = parsed
		if obj, ok := parsed.(map[string]any); ok {
			if title := summarizeToolTitle(name, obj); title != "" {
				meta.title = title
			}
		}
	} else {
		meta.rawInput = string(rawArgs)
	}
	return meta
}

func classifyToolKind(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "read", "read_file":
		return "read"
	case "edit", "write_file", "edit_file":
		return "edit"
	case "bash", "shell", "exec", "run_command":
		return "execute"
	case "glob", "search":
		return "search"
	default:
		if strings.Contains(lower, "read") {
			return "read"
		}
		if strings.Contains(lower, "search") || strings.Contains(lower, "grep") || strings.Contains(lower, "find") {
			return "search"
		}
		return "other"
	}
}

func summarizeToolTitle(name string, args map[string]any) string {
	for _, key := range []string{"command", "path", "file_path", "pattern", "query", "url"} {
		if v, ok := args[key].(string); ok && strings.TrimSpace(v) != "" {
			s := strings.TrimSpace(v)
			if len(s) > 120 {
				s = s[:120] + "..."
			}
			return name + ": " + s
		}
	}
	return name
}

func extractToolResultText(ev agent.Event) string {
	if ev.Message != nil {
		var parts []string
		for _, block := range ev.Message.Content {
			if block.Type == "text" && block.Text != "" {
				parts = append(parts, block.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	if ev.Output != "" {
		return ev.Output
	}
	return ev.Error
}

func contentBlocksToAgentMessage(blocks []ContentBlock) (agent.Message, error) {
	if len(blocks) == 0 {
		return agent.Message{}, errors.New("prompt must contain at least one content block")
	}
	var out []agent.Block
	for _, b := range blocks {
		switch b.Type {
		case "text":
			out = append(out, agent.Block{Type: "text", Text: b.Text})
		case "image":
			if b.Data != "" && b.MIMEType != "" {
				out = append(out, agent.Block{Type: "image", Data: b.Data, MIMEType: b.MIMEType})
			}
		case "resource":
			if b.Resource != nil {
				if b.Resource.Text != "" {
					header := b.Resource.URI
					if header != "" {
						out = append(out, agent.Block{Type: "text", Text: fmt.Sprintf("<resource uri=%q>\n%s\n</resource>", header, b.Resource.Text)})
					} else {
						out = append(out, agent.Block{Type: "text", Text: b.Resource.Text})
					}
				} else if b.Resource.Blob != "" && strings.HasPrefix(b.Resource.MIMEType, "image/") {
					out = append(out, agent.Block{Type: "image", Data: b.Resource.Blob, MIMEType: b.Resource.MIMEType})
				}
			}
		case "resource_link":
			label := b.Title
			if label == "" {
				label = b.Name
			}
			if label == "" {
				label = b.URI
			}
			if b.URI != "" {
				out = append(out, agent.Block{Type: "text", Text: fmt.Sprintf("[resource: %s (%s)]", label, b.URI)})
			}
		}
	}
	if len(out) == 0 {
		return agent.Message{}, errors.New("prompt contained no supported content blocks")
	}
	return agent.Message{Role: "user", Content: out}, nil
}

func agentBlockToContentBlock(block agent.Block) (ContentBlock, bool) {
	switch block.Type {
	case "text":
		if block.Text == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "text", Text: block.Text}, true
	case "image":
		if block.Data == "" || block.MIMEType == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "image", Data: block.Data, MIMEType: block.MIMEType}, true
	default:
		return ContentBlock{}, false
	}
}

func newShortID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "msg"
	}
	return "msg_" + hex.EncodeToString(raw[:])
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
