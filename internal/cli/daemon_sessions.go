package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
)

func (c *daemonConversation) newSession(ctx context.Context, p acp.NewSessionParams) (string, error) {
	return c.selectSession(ctx, "session/new", p)
}

func (c *daemonConversation) selectSession(ctx context.Context, method string, params any) (string, error) {
	var result acp.NewSessionResultV2
	if err := c.rpc.call(ctx, method, params, &result); err != nil {
		return "", err
	}
	c.mu.Lock()
	c.selecting = result.SessionID
	c.selectionUpdate, c.selectionSettled = nil, false
	c.mu.Unlock()
	snap, err := c.snapshot(ctx, result.SessionID, false)
	c.mu.Lock()
	old := c.id
	if result.SessionID != old && err == nil {
		c.selection++
		c.id, c.cwd = result.SessionID, snap.CWD
		c.running, c.background = snap.Running, snap.Background
		if c.selectionUpdate != nil {
			c.background = c.selectionUpdate.Background
			if c.selectionUpdate.State != "idle" {
				c.running = true
			} else if c.selectionUpdate.StopReason != "" {
				c.running = false
			}
		}
		if c.selectionSettled {
			c.running = false
		}
		c.config, c.commands = result.ConfigOptions, result.AvailableCommands
	}
	c.selecting, c.selectionUpdate, c.selectionSettled = "", nil, false
	c.mu.Unlock()
	if err != nil {
		return "", err
	}

	if old != "" && old != result.SessionID {
		detachCtx, cancel := c.rpc.controlContext()
		defer cancel()
		if err := c.rpc.call(detachCtx, "dura/detach", acp.LocalSessionParams{SessionID: old}, nil); err != nil {
			_, _ = fmt.Fprintf(c.rpc.stderr, "detach previous durad session: %v\n", err)
		}
		c.enqueueEvent(result.SessionID, agent.Event{Type: agent.EventBranchChanged})
	}
	return result.SessionID, nil
}

func (c *daemonConversation) SavedSessions(ctx context.Context, all bool) ([]sdk.SavedSession, error) {
	cwd := c.WorkingDirectory()
	if all {
		cwd = ""
	}
	var result acp.ListSessionsResult
	if err := c.rpc.call(ctx, "session/list", acp.ListSessionsParams{CWD: cwd}, &result); err != nil {
		return nil, err
	}
	items := make([]sdk.SavedSession, 0, len(result.Sessions))
	for _, sess := range result.Sessions {
		var stamp time.Time
		if sess.UpdatedAt != "" {
			parsed, err := time.Parse(time.RFC3339, sess.UpdatedAt)
			if err != nil {
				_, _ = fmt.Fprintf(c.rpc.stderr, "parse durad session timestamp %q: %v\n", sess.UpdatedAt, err)
			} else {
				stamp = parsed
			}
		}
		items = append(items, sdk.SavedSession{ID: sess.SessionID, CWD: sess.CWD, Path: sess.SessionID, Name: sess.Title, Engine: "durable", Modified: stamp})
	}
	return items, nil
}

func (c *daemonConversation) resolveSaved(ctx context.Context, selector string) (sdk.SavedSession, error) {
	items, err := c.SavedSessions(ctx, true)
	if err != nil {
		return sdk.SavedSession{}, err
	}
	id, err := savedSelector(selector)
	if err != nil {
		return sdk.SavedSession{}, err
	}
	var matches []sdk.SavedSession
	for _, item := range items {
		if item.ID == id {
			return item, nil
		}
		if strings.HasPrefix(item.ID, id) {
			matches = append(matches, item)
		}
	}
	switch len(matches) {
	case 0:
		return sdk.SavedSession{}, fmt.Errorf("no saved durad session %q", selector)
	case 1:
		return matches[0], nil
	default:
		return sdk.SavedSession{}, fmt.Errorf("ambiguous saved session %q (%d matches)", selector, len(matches))
	}
}

func (c *daemonConversation) OpenSession(ctx context.Context, path string) error {
	item, err := c.resolveSaved(ctx, path)
	if err != nil {
		return err
	}
	_, err = c.selectSession(ctx, "session/resume", acp.ResumeSessionParams{SessionID: item.ID, CWD: item.CWD})
	return err
}

func (c *daemonConversation) ForkAt(ctx context.Context, entryID string) (string, error) {
	if entryID == "" {
		return "", errors.New("entryId is required")
	}
	return c.fork(ctx, entryID, true)
}

func (c *daemonConversation) fork(ctx context.Context, entryID string, before bool) (string, error) {
	id, _ := c.session()
	return c.selectSession(ctx, "session/fork", acp.ForkSessionParams{
		SessionID: id, CWD: c.WorkingDirectory(), EntryID: entryID, BeforeEntry: before,
	})
}

func (c *daemonConversation) Path() string {
	id, _ := c.session()
	return id
}

func (c *daemonConversation) configOption(id string) acp.SessionConfigOptionV2 {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, option := range c.config {
		if option.ConfigID == id {
			return option
		}
	}
	return acp.SessionConfigOptionV2{}
}

func (c *daemonConversation) setConfig(ctx context.Context, key, value string) error {
	id, _ := c.session()
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var result acp.SetConfigOptionResultV2
	if err := c.rpc.call(ctx, "session/set_config_option", acp.SetConfigOptionParams{
		SessionID: id, ConfigID: key, Type: "select", Value: raw,
	}, &result); err != nil {
		return err
	}
	c.mu.Lock()
	if c.id == id {
		c.config = result.ConfigOptions
	}
	c.mu.Unlock()
	return nil
}

func (c *daemonConversation) Model() string { return c.configOption("model").CurrentValue }

func daemonModel(selector, name string) provider.Model {
	endpoint, id, ok := strings.Cut(selector, "/")
	if !ok {
		return provider.Model{ID: selector, Name: name}
	}
	if base, effort, ok := strings.Cut(id, ":"); ok {
		if level, err := provider.ParseThinkingLevel(effort); err == nil {
			return provider.Model{Provider: endpoint, ID: base, Name: name, Thinking: level}
		}
	}
	return provider.Model{Provider: endpoint, ID: id, Name: name}
}

func (c *daemonConversation) AvailableModels() []provider.Model {
	config := c.configOption("model")
	models := make([]provider.Model, 0, len(config.Options))
	for _, value := range config.Options {
		models = append(models, daemonModel(value.Value, value.Name))
	}
	return models
}

func (c *daemonConversation) CurrentModel() provider.Model {
	selector := c.Model()
	model := daemonModel(selector, selector)
	model.Name = model.ID
	thinking := c.configOption("thought_level")
	if level, err := provider.ParseThinkingLevel(thinking.CurrentValue); err == nil {
		model.Thinking = level
	}
	for _, option := range thinking.Options {
		if level, err := provider.ParseThinkingLevel(option.Value); err == nil && level != provider.ThinkingDefault {
			model.ThinkingLevels = append(model.ThinkingLevels, level)
		}
	}
	return model
}

func (c *daemonConversation) SetRPCModel(endpoint, model string) (provider.Model, error) {
	if endpoint != "" {
		model = qualifyModel(endpoint, model)
	}
	ctx, cancel := c.rpc.controlContext()
	defer cancel()
	if err := c.setConfig(ctx, "model", model); err != nil {
		return provider.Model{}, err
	}
	return c.CurrentModel(), nil
}

func (c *daemonConversation) SetEffort(level string) error {
	ctx, cancel := c.rpc.controlContext()
	defer cancel()
	return c.setConfig(ctx, "thought_level", level)
}

func (c *daemonConversation) CycleThinkingLevel() (provider.ThinkingLevel, error) {
	current := c.CurrentModel()
	levels := current.ThinkingLevels
	if len(levels) < 2 {
		return "", nil
	}
	next := levels[(slices.Index(levels, current.Thinking)+1)%len(levels)]
	return next, c.SetEffort(string(next))
}
