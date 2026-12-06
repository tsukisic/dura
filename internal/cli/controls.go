package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/tsukisic/dura/provider"
)

func (c *commandSet) AvailableModels() []provider.Model {
	return c.routes.availableModels(c.CurrentModel())
}

func (c *commandSet) CurrentModel() provider.Model {
	model, _ := c.routes.registry.Load().Resolve(c.session.Model())
	return model
}

func (c *commandSet) SetRPCModel(providerID, modelID string) (provider.Model, error) {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	selector := strings.TrimSpace(modelID)
	if selector == "" {
		return provider.Model{}, errors.New("modelId is required")
	}
	if providerID != "" {
		selector = qualifyModel(providerID, selector)
	}
	model, err := c.routes.registry.Load().Resolve(selector)
	if err != nil {
		return provider.Model{}, err
	}
	if err := c.session.SetModel(model.Selector()); err != nil {
		return provider.Model{}, err
	}
	return model, nil
}

func sameModel(a, b provider.Model) bool {
	return a.Provider == b.Provider && a.ID == b.ID
}

func (c *commandSet) AvailableThinkingLevels() []provider.ThinkingLevel {
	levels := c.CurrentModel().ThinkingLevels
	if len(levels) == 0 {
		return []provider.ThinkingLevel{provider.ThinkingOff}
	}
	return levels
}

func (c *commandSet) SetThinkingLevel(value string) error {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	level, err := provider.ParseThinkingLevel(value)
	if err != nil {
		return err
	}
	if level == provider.ThinkingDefault {
		return errors.New("level is required")
	}
	return c.applyThinking(level)
}

func (c *commandSet) SetEffort(value string) error {
	if strings.EqualFold(strings.TrimSpace(value), "default") {
		c.modelControlMu.Lock()
		defer c.modelControlMu.Unlock()
		return c.applyThinking(provider.ThinkingDefault)
	}
	return c.SetThinkingLevel(value)
}

func (c *commandSet) CycleThinkingLevel() (provider.ThinkingLevel, error) {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	levels := c.AvailableThinkingLevels()
	if len(levels) <= 1 {
		return "", nil
	}
	current := c.CurrentModel().Thinking
	if current == provider.ThinkingDefault {
		current = provider.ThinkingOff
	}
	level := levels[(slices.Index(levels, current)+1)%len(levels)]
	return level, c.applyThinking(level)
}

func (c *commandSet) applyThinking(level provider.ThinkingLevel) error {
	model := c.CurrentModel()
	if level == provider.ThinkingOff && len(model.ThinkingLevels) == 0 {
		return nil
	}
	model, err := model.WithThinking(level)
	if err != nil {
		return err
	}
	return c.session.SetModel(model.Selector())
}

func (c *commandSet) SetSessionName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("session name cannot be empty")
	}
	if c.session.Path() == "" {
		c.mu.Lock()
		c.memorySessionName = name
		c.mu.Unlock()
		return nil
	}
	_, err := c.sessionName(name)
	return err
}

func (c *commandSet) SessionName() (string, error) {
	if c.session.Path() == "" {
		c.mu.RLock()
		defer c.mu.RUnlock()
		return c.memorySessionName, nil
	}
	return c.sessionName("")
}

func (c *commandSet) WorkingDirectory() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.res.CWD
}

func (c *commandSet) NewSession(ctx context.Context, parent string) (string, error) {
	c.mu.RLock()
	dir := c.dir
	c.mu.RUnlock()
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	path := filepath.Join(dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+c.suffix())
	return path, c.newSession(ctx, path, parent)
}

func (c *commandSet) newSession(ctx context.Context, path, parent string) error {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	model, err := c.routes.registry.Load().Resolve(c.session.Model())
	if err != nil {
		return err
	}
	return c.session.NewSessionWithModel(ctx, path, parent, model.Selector())
}

func (c *commandSet) ExpandQueuedInput(text string) (string, error) {
	if expanded, ok := c.ExpandSkillInput(text); ok {
		return expanded, nil
	}
	name, slash := strings.CutPrefix(strings.TrimSpace(text), "/")
	if slash {
		if split := strings.IndexFunc(name, unicode.IsSpace); split >= 0 {
			name = name[:split]
		}
		if slices.Contains(c.Names(), name) {
			return "", fmt.Errorf("/%s is a command. Call it through prompt", name)
		}
	}
	return text, nil
}

// ExpandSkillInput renders an explicit skill invocation without running it.
func (c *commandSet) ExpandSkillInput(text string) (string, bool) {
	name, ok := strings.CutPrefix(strings.TrimSpace(text), "/skill:")
	if !ok {
		return text, false
	}
	args := ""
	if split := strings.IndexFunc(name, unicode.IsSpace); split >= 0 {
		name, args = name[:split], strings.TrimSpace(name[split:])
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, skill := range c.res.Skills {
		if skill.Name == name {
			return skill.Render(args), true
		}
	}
	return text, false
}
