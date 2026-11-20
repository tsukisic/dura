package rpc

import (
	"context"
	"errors"
	"slices"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
)

type modelControls interface {
	AvailableModels() []provider.Model
	CurrentModel() provider.Model
	SetRPCModel(string, string) (provider.Model, error)
	CycleModel() (*provider.Model, bool, error)
	ScopedModels() []provider.Model
	SetScopedModels([]string) error
	AvailableThinkingLevels() []provider.ThinkingLevel
	SetThinkingLevel(string) error
	CycleThinkingLevel() (provider.ThinkingLevel, error)
}

type queueControls interface {
	Queue(context.Context, bool) (session.Queue, error)
}

type sessionNames interface {
	SessionName() (string, error)
	SetSessionName(string) error
}

func capability[T any](s *server) T {
	for _, provider := range s.commands {
		if capability, ok := provider.(T); ok {
			return capability
		}
	}
	capability, _ := s.convo.(T)
	return capability
}

func (s *server) liveControls() *session.Controls {
	if c := capability[interface{ Controls() *session.Controls }](s); c != nil {
		return c.Controls()
	}
	return nil
}

func wireModel(model provider.Model) object {
	levels := model.ThinkingLevels
	return object{"id": model.ID, "name": model.Name, "provider": model.Provider, "api": model.API,
		"baseUrl": model.BaseURL, "reasoning": slices.ContainsFunc(levels, func(level provider.ThinkingLevel) bool { return level != provider.ThinkingOff }),
		"contextWindow": model.ContextWindow, "maxTokens": model.MaxTokens, "thinkingLevels": levels,
	}
}

func wireModels(models []provider.Model) []object {
	result := make([]object, 0, len(models))
	for _, model := range models {
		value := wireModel(model)
		value["thinkingLevel"] = wireThinking(model.Thinking)
		result = append(result, value)
	}
	return result
}

func wireThinking(level provider.ThinkingLevel) provider.ThinkingLevel {
	if level == provider.ThinkingDefault {
		return provider.ThinkingOff
	}
	return level
}

func (s *server) handleModels(req request) bool {
	switch req.Type {
	case "set_model", "get_available_models", "cycle_model", "get_scoped_models", "set_scoped_models",
		"get_available_thinking_levels", "set_thinking_level", "cycle_thinking_level":
	default:
		return false
	}
	c := capability[modelControls](s)
	if c == nil {
		if req.Type == "set_model" || req.Type == "get_available_models" {
			return false
		}
		s.unavailable(req)
		return true
	}
	var data any
	var err error
	switch req.Type {
	case "set_model":
		var model provider.Model
		model, err = c.SetRPCModel(req.Provider, req.ModelID)
		data = wireModel(model)
	case "get_available_models":
		data = object{"models": wireModels(c.AvailableModels())}
	case "cycle_model":
		var model *provider.Model
		var scoped bool
		model, scoped, err = c.CycleModel()
		data = explicitNull()
		if model != nil {
			data = object{"model": wireModel(*model), "isScoped": scoped, "thinkingLevel": wireThinking(model.Thinking)}
		}
	case "get_scoped_models":
		data = object{"models": wireModels(c.ScopedModels())}
	case "set_scoped_models":
		if req.Models == nil {
			err = errors.New("models array is required")
		} else {
			err = c.SetScopedModels(req.Models)
		}
	case "get_available_thinking_levels":
		data = object{"levels": c.AvailableThinkingLevels()}
	case "set_thinking_level":
		err = c.SetThinkingLevel(req.Level)
	case "cycle_thinking_level":
		var level provider.ThinkingLevel
		level, err = c.CycleThinkingLevel()
		data = explicitNull()
		if level != provider.ThinkingDefault {
			data = object{"level": level}
		}
	}
	s.reply(req, data, err)
	return true
}

func explicitNull() any {
	return (*struct{})(nil)
}

func (s *server) handleControls(req request) bool {
	if s.handleModels(req) {
		return true
	}
	switch req.Type {
	case "clear_queue":
		if c := capability[queueControls](s); c != nil {
			queue, err := c.Queue(s.ctx, true)
			s.reply(req, queue, err)
		} else {
			s.unavailable(req)
		}
	case "set_session_name":
		if c := capability[sessionNames](s); c != nil {
			s.reply(req, nil, c.SetSessionName(req.Name))
		} else {
			s.unavailable(req)
		}
	case "bash":
		s.bash(req)
	case "abort_bash":
		s.abortBash()
		s.reply(req, nil, nil)
	case "set_steering_mode", "set_follow_up_mode", "set_auto_compaction", "set_auto_retry", "abort_retry":
		c := s.liveControls()
		if c == nil {
			s.unavailable(req)
			return true
		}
		var err error
		switch req.Type {
		case "set_steering_mode", "set_follow_up_mode":
			err = c.SetQueueMode(req.Type == "set_steering_mode", req.Mode)
		case "abort_retry":
			c.AbortRetry()
		case "set_auto_compaction", "set_auto_retry":
			if req.Enabled == nil {
				err = errors.New("enabled must be a boolean")
			} else if req.Type == "set_auto_compaction" {
				c.SetAutoCompaction(*req.Enabled)
			} else {
				c.SetAutoRetry(*req.Enabled)
			}
		}
		s.reply(req, nil, err)
	default:
		return false
	}
	return true
}

func (s *server) controlState(data object) {
	if c := capability[modelControls](s); c != nil {
		model := c.CurrentModel()
		data["model"] = wireModel(model)
		data["thinkingLevel"] = wireThinking(model.Thinking)
	}
	if c := s.liveControls(); c != nil {
		data["steeringMode"], data["followUpMode"] = c.QueueModes()
		data["autoCompactionEnabled"], data["autoRetryEnabled"] = c.AutoCompaction(), c.AutoRetry()
	}
	if c := capability[queueControls](s); c != nil {
		if queue, err := c.Queue(s.ctx, false); err == nil {
			data["pendingMessageCount"] = len(queue.Steering) + len(queue.FollowUp)
		}
	}
	if c := capability[interface{ ParentSession() (string, error) }](s); c != nil {
		if parent, err := c.ParentSession(); err == nil && parent != "" {
			data["parentSession"] = parent
		}
	}
	if c := capability[sessionNames](s); c != nil {
		if name, err := c.SessionName(); err == nil && name != "" {
			data["sessionName"] = name
		}
	}
}
