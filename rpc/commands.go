package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

type object map[string]any

type treeConversation interface {
	Entries() []session.Entry
	Head() string
}

type modelInfo struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Provider string `json:"provider,omitempty"`
}

func (s *server) handle(line []byte) {
	var req request
	line = bytes.TrimSpace(line)
	if line[0] != '{' {
		s.reply(request{Type: "parse"}, nil, errors.New("failed to parse command: expected a JSON object"))
		return
	}
	if err := json.Unmarshal(line, &req); err != nil {
		s.reply(request{ID: req.ID, Type: "parse"}, nil, fmt.Errorf("failed to parse command: %w", err))
		return
	}
	if req.Type == "" {
		req.Type = "parse"
		s.reply(req, nil, errors.New("command type is required"))
		return
	}
	if req.Type == sdk.UIAutocompleteType {
		s.runAutocomplete(req)
		return
	}
	if req.Type == sdk.UIActionType {
		s.runUIAction(req)
		return
	}
	if host := s.command(req.Type); host != nil {
		s.runHost(req, host, req.Type, req.hostArgs(), false)
		return
	}

	if s.handleControls(req) || s.handleDurableTools(req, line) {
		return
	}

	switch req.Type {
	case "prompt":
		s.prompt(req)
	case "steer", "follow_up":
		s.queue(req, req.Type == "follow_up")
	case "abort":
		s.abort()
		s.reply(req, nil, nil)
	case "resume":
		if c, ok := s.convo.(sdk.Resumer); ok {
			s.start(req, true, func(ctx context.Context) (any, error) { return nil, c.Resume(ctx) })
		} else {
			s.unavailable(req)
		}
	case "get_state":
		data := s.state()
		s.controlState(data)
		s.reply(req, data, nil)
	case "get_messages":
		s.reply(req, object{"messages": wireMessages(s.convo.Messages())}, nil)
	case "copy", "get_last_assistant_text":
		messages := s.convo.Messages()
		var text any
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].Role == "assistant" {
				text = messageText(messages[i])
				break
			}
		}
		s.reply(req, object{"text": text}, nil)
	case "get_commands":
		s.reply(req, object{"commands": s.listCommands()}, nil)
	case "new_session", "open", "switch_session", "clone", "import", "export", "export_html":
		s.workspaceCommand(req)
	case "set_model":
		s.setModel(req)
	case "get_available_models":
		if c, ok := s.convo.(interface{ Models() []string }); ok {
			models := make([]modelInfo, 0)
			for _, id := range c.Models() {
				models = append(models, modelInfo{ID: id, Name: id, Provider: s.provider()})
			}
			s.reply(req, object{"models": models}, nil)
		} else {
			s.unavailable(req)
		}
	case "compact":
		s.compact(req)
	case "fork":
		s.fork(req)
	case "get_entries", "get_tree", "get_fork_messages":
		s.inspectTree(req)
	case "get_session_stats":
		s.reply(req, s.stats(), nil)
	default:
		s.unavailable(req)
	}
}

func (s *server) unavailable(req request) {
	s.reply(req, nil, fmt.Errorf("unsupported command: %s", req.Type))
}

func (s *server) command(name string) sdk.Commands {
	for _, commands := range s.commands {
		if commands != nil && slices.Contains(commands.Names(), name) {
			return commands
		}
	}
	return nil
}

func (s *server) listCommands() []object {
	result := make([]object, 0)
	seen := make(map[string]bool)
	for _, commands := range s.commands {
		if commands == nil {
			continue
		}
		for _, name := range commands.Names() {
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			result = append(result, object{"name": name, "source": "extension"})
		}
	}
	return result
}

func (req request) hostArgs() string {
	if req.Args != "" {
		return req.Args
	}
	switch req.Type {
	case "open", "switch_session":
		return req.SessionPath
	case "clone", "export", "export_html":
		return req.OutputPath
	case "import":
		if req.InputPath != "" {
			return req.InputPath
		}
		return req.SessionPath
	case "new_session":
		return req.ParentSession
	}
	return ""
}

func (s *server) workspaceCommand(req request) {
	name := req.Type
	switch req.Type {
	case "new_session":
		if req.ParentSession != "" {
			host := capability[interface {
				NewSession(context.Context, string) (string, error)
			}](s)
			if host == nil {
				s.unavailable(req)
				return
			}
			s.start(req, false, func(ctx context.Context) (any, error) {
				path, err := host.NewSession(ctx, req.ParentSession)
				return sessionTransitionReply(path, err)
			})
			return
		}
		name = "new"
	case "open", "switch_session":
		if host := capability[interface {
			OpenSession(context.Context, string) error
		}](s); host != nil {
			s.start(req, false, func(ctx context.Context) (any, error) {
				s.hostMu.Lock()
				defer s.hostMu.Unlock()
				err := host.OpenSession(ctx, req.hostArgs())
				path := ""
				if c, ok := s.convo.(interface{ Path() string }); ok {
					path = c.Path()
				}
				return sessionTransitionReply(path, err)
			})
			return
		}
		name = "open"
	case "export_html":
		name = "export"
	}
	host := s.command(name)
	if host == nil {
		s.unavailable(req)
		return
	}
	s.runHost(req, host, name, req.hostArgs(), false)
}

func (s *server) runHost(req request, host sdk.Commands, name, args string, viaPrompt bool) {
	s.workers.Go(func() {
		s.hostMu.Lock()
		defer s.hostMu.Unlock()
		if s.ctx.Err() != nil {
			return
		}
		text, err := host.Run(s.ctx, name, args)
		if errors.Is(err, agent.ErrHookCanceled) && (req.Type == "new_session" || req.Type == "switch_session" || req.Type == "clone") {
			s.reply(req, object{"cancelled": true}, nil)
			return
		}
		data := object{"text": text}
		if viaPrompt {
			data["disposition"] = "handled"
		} else {
			switch req.Type {
			case "new_session", "open", "switch_session", "clone", "import":
				data = object{"cancelled": false}
				if c, ok := s.convo.(interface{ Path() string }); ok && c.Path() != "" {
					data["path"] = c.Path()
				}
			case "export", "export_html":
				data = object{"path": text}
			}
		}
		s.reply(req, data, err)
	})
}

func (s *server) prompt(req request) {
	if req.StreamingBehavior != "" && req.StreamingBehavior != "steer" && req.StreamingBehavior != "followUp" {
		s.reply(req, nil, errors.New("streamingBehavior must be steer or followUp"))
		return
	}
	text := strings.TrimSpace(req.Message)
	expanded, expands := text, false
	if host := capability[interface{ ExpandPromptInput(string) (string, bool) }](s); host != nil {
		expanded, expands = host.ExpandPromptInput(req.Message)
	}
	if name, slash := strings.CutPrefix(text, "/"); slash && !expands && len(req.Images) == 0 {
		args := ""
		if i := strings.IndexFunc(name, unicode.IsSpace); i >= 0 {
			name, args = name[:i], strings.TrimSpace(name[i:])
		}
		if host := s.command(name); host != nil {
			s.runHost(req, host, name, args, true)
			return
		}
		if name == "auth" {
			s.reply(req, nil, errors.New("use /login or /logout here, or run gopi auth in your shell"))
			return
		}
	}
	if req.StreamingBehavior != "" && s.activeOrBusy() {
		s.queue(req, req.StreamingBehavior == "followUp")
		return
	}
	if expands {
		req.Message = expanded
	}
	message, err := req.userMessage()
	if err != nil {
		s.reply(req, nil, err)
		return
	}
	s.start(req, true, func(ctx context.Context) (any, error) { return nil, s.convo.PromptMessage(ctx, message) })
}

func (req request) userMessage() (agent.Message, error) {
	message := agent.Message{Role: "user"}
	if strings.TrimSpace(req.Message) != "" {
		message.Content = append(message.Content, agent.Block{Type: "text", Text: req.Message})
	}
	for _, image := range req.Images {
		if image.Type != "image" || image.MIMEType == "" || image.Data == "" {
			return agent.Message{}, errors.New("images require type image, mimeType, and data")
		}
		message.Content = append(message.Content, agent.Block{Type: "image", MIMEType: image.MIMEType, Data: image.Data})
	}
	if len(message.Content) == 0 {
		return agent.Message{}, errors.New("prompt is empty")
	}
	return message, nil
}

func (s *server) activeOrBusy() bool {
	s.mu.Lock()
	active := s.active != nil
	s.mu.Unlock()
	return active || s.convo.Busy()
}

func (s *server) queue(req request, followUp bool) {
	if host := capability[interface{ ExpandQueuedInput(string) (string, error) }](s); host != nil {
		text, err := host.ExpandQueuedInput(req.Message)
		if err != nil {
			s.reply(req, nil, err)
			return
		}
		req.Message = text
	}
	message, err := req.userMessage()
	if err != nil {
		s.reply(req, nil, err)
		return
	}
	input := queuedInput{request: req, message: message, followUp: followUp}
	if !s.deferQueueDuringStart(input) {
		s.enqueue(input)
	}
}

func (s *server) enqueue(input queuedInput) {
	req, message, followUp := input.request, input.message, input.followUp
	var err error
	if c, ok := s.convo.(sdk.MessageQueue); ok {
		queue := c.SteerMessage
		if followUp {
			queue = c.FollowUpMessage
		}
		err = queue(message)
	} else if len(req.Images) != 0 {
		err = errors.New("the conversation does not support images in queued messages")
	} else {
		queue := s.convo.Steer
		if followUp {
			queue = s.convo.FollowUp
		}
		err = queue(req.Message)
	}
	s.reply(req, object{"disposition": "queued"}, err)
}

func (s *server) provider() string {
	if c, ok := s.convo.(interface{ Provider() string }); ok {
		return c.Provider()
	}
	return ""
}

func (s *server) setModel(req request) {
	c, ok := s.convo.(interface{ SetModel(string) error })
	if !ok {
		s.unavailable(req)
		return
	}
	provider := s.provider()
	if provider != "" && req.Provider != "" && provider != req.Provider {
		s.reply(req, nil, fmt.Errorf("conversation provider is %s", provider))
		return
	}
	id := strings.TrimSpace(req.ModelID)
	if id == "" {
		s.reply(req, nil, errors.New("modelId is required"))
		return
	}
	info := modelInfo{ID: id, Name: id, Provider: provider}
	if info.Provider == "" {
		info.Provider = req.Provider
	}
	if err := c.SetModel(id); err != nil {
		s.reply(req, nil, err)
		return
	}
	s.mu.Lock()
	s.current = info
	s.writeReply(req, info, nil)
	s.mu.Unlock()
}

func (s *server) state() object {
	count, busy := len(s.convo.Messages()), s.convo.Busy()
	path := ""
	if c, ok := s.convo.(interface{ Path() string }); ok {
		path = c.Path()
	}
	model := modelInfo{Provider: s.provider()}
	if c, ok := s.convo.(interface{ Model() string }); ok {
		model.ID = c.Model()
		model.Name = model.ID
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if model.ID == "" {
		model = s.current
	}
	compacting := s.events.compacting || (s.active != nil && s.active.request.Type == "compact")
	streaming := !compacting && (busy || s.active != nil && s.active.prompt)
	data := object{
		"isStreaming": streaming, "isCompacting": compacting, "messageCount": count,
		"thinkingLevel": "off", "steeringMode": "all", "followUpMode": "all", "autoCompactionEnabled": false,
	}
	if model.ID != "" {
		data["model"] = model
	}
	if path != "" {
		data["sessionFile"] = path
	}
	return data
}

func (s *server) compact(req request) {
	c, ok := s.convo.(sdk.Compactor)
	if !ok {
		s.unavailable(req)
		return
	}

	keepLast := 4
	if req.KeepLast != nil {
		keepLast = *req.KeepLast
	}
	if keepLast < 0 {
		s.reply(req, nil, errors.New("keepLast must be non-negative"))
		return
	}
	s.start(req, false, func(ctx context.Context) (any, error) {
		tokensBefore := session.EstimateInputTokens(agent.Request{Messages: s.convo.Messages()})
		var err error
		if req.CustomInstructions != "" {
			custom, ok := s.convo.(sdk.InstructedCompactor)
			if !ok {
				return nil, errors.New("custom compaction instructions are unavailable")
			}
			err = custom.CompactWithInstructions(ctx, keepLast, req.CustomInstructions)
		} else {
			err = c.Compact(ctx, keepLast)
		}
		if err != nil {
			return nil, err
		}
		if history, ok := s.convo.(treeConversation); ok {
			entries := history.Entries()
			if len(entries) > 0 && entries[len(entries)-1].Compaction != nil {
				entry := entries[len(entries)-1].Compaction
				data := object{"summary": entry.Summary, "firstKeptEntryId": entry.FirstKeptID,
					"tokensBefore": tokensBefore, "estimatedTokensAfter": session.EstimateInputTokens(agent.Request{Messages: s.convo.Messages()}),
				}
				if usage := entries[len(entries)-1].Usage; usage != nil {
					data["usage"] = wireUsage(usage)
				}
				return data, nil
			}
		}
		return object{}, nil
	})
}

func (s *server) fork(req request) {
	host := capability[sdk.SessionForker](s)
	history, ok := s.convo.(treeConversation)
	if host == nil || !ok {
		s.unavailable(req)
		return
	}
	if req.EntryID == nil || *req.EntryID == "" {
		s.reply(req, nil, errors.New("entryId is required"))
		return
	}
	s.start(req, false, func(ctx context.Context) (any, error) {
		for _, entry := range forkMessages(history) {
			if entry.ID == *req.EntryID {
				_, err := host.ForkAt(ctx, entry.ID)
				if errors.Is(err, agent.ErrHookCanceled) {
					return object{"cancelled": true}, nil
				}
				return object{"text": messageText(*entry.Message), "cancelled": false}, err
			}
		}
		return nil, fmt.Errorf("user message %q is unavailable on the active branch", *req.EntryID)
	})
}

func forkMessages(history treeConversation) []session.Entry {
	head := history.Head()
	entries := history.Entries()
	var messages []session.Entry
	for i := len(entries) - 1; i >= 0 && head != ""; i-- {
		entry := entries[i]
		if entry.ID != head {
			continue
		}
		if entry.Message != nil && entry.Message.Role == "user" && strings.TrimSpace(messageText(*entry.Message)) != "" {
			messages = append(messages, entry)
		}
		head = entry.ParentID
	}
	slices.Reverse(messages)
	return messages
}

func (s *server) inspectTree(req request) {
	c, ok := s.convo.(treeConversation)
	if !ok {
		s.unavailable(req)
		return
	}
	head := c.Head()
	entries := c.Entries()
	var leaf any
	if head != "" {
		leaf = head
	}
	switch req.Type {
	case "get_entries":
		if req.Since != nil {
			i := slices.IndexFunc(entries, func(entry session.Entry) bool { return entry.ID == *req.Since })
			if i < 0 {
				s.reply(req, nil, fmt.Errorf("entry not found: %s", *req.Since))
				return
			}
			entries = entries[i+1:]
		}
		result := make([]object, 0, len(entries))
		for _, entry := range entries {
			result = append(result, wireEntry(entry))
		}
		s.reply(req, object{"entries": result, "leafId": leaf}, nil)
	case "get_tree":
		s.reply(req, object{"tree": wireTree(entries), "leafId": leaf}, nil)
	case "get_fork_messages":
		messages := make([]object, 0)
		for _, entry := range forkMessages(c) {
			messages = append(messages, object{"entryId": entry.ID, "text": messageText(*entry.Message)})
		}
		s.reply(req, object{"messages": messages}, nil)
	}
}

func (s *server) stats() object {
	messages := s.convo.Messages()
	result := object{"totalMessages": len(messages), "userMessages": 0, "assistantMessages": 0, "toolResults": 0, "toolCalls": 0}
	for _, message := range messages {
		switch message.Role {
		case "user":
			result["userMessages"] = result["userMessages"].(int) + 1
		case "assistant":
			result["assistantMessages"] = result["assistantMessages"].(int) + 1
		case "tool":
			result["toolResults"] = result["toolResults"].(int) + 1
		}
		for _, block := range message.Content {
			if block.Type == "tool_call" {
				result["toolCalls"] = result["toolCalls"].(int) + 1
			}
		}
	}
	return result
}

func sessionTransitionReply(path string, err error) (object, error) {
	if errors.Is(err, agent.ErrHookCanceled) {
		return object{"cancelled": true}, nil
	}
	return object{"cancelled": false, "path": path}, err
}
