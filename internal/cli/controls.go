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

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

func (c *commandSet) AvailableModels() []provider.Model {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.routes.direct != nil {
		return []provider.Model{c.currentModel()}
	}
	return c.routes.availableModels(c.currentModel())
}

func (c *commandSet) CurrentModel() provider.Model {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.currentModel()
}

func (c *commandSet) currentModel() provider.Model {
	selector := c.session.Model()
	if c.routes.direct == nil {
		if model, err := c.routes.registry.Resolve(selector); err == nil {
			return model
		}
	}
	id, level := splitLevel(selector)
	model := provider.Model{ID: id, Name: id, Thinking: level}
	if c.routes.direct != nil {
		config := c.routes.direct
		model.Provider, model.API, model.BaseURL = "custom", config.API, config.BaseURL
		model.MaxTokens, model.DeepSeekThinking = config.MaxTokens, config.DeepSeekThinking
		model.ThinkingLevels = []provider.ThinkingLevel{provider.ThinkingOff}
		if config.DeepSeekThinking {
			model.ThinkingLevels = append(model.ThinkingLevels, provider.ThinkingHigh, provider.ThinkingMax)
		} else if config.API == provider.OpenAIResponses || config.API == provider.AnthropicMessages {
			model.ThinkingLevels = append(model.ThinkingLevels, provider.ThinkingLow, provider.ThinkingMedium, provider.ThinkingHigh)
		}
	}
	return model
}

func (c *commandSet) SetRPCModel(providerID, modelID string) (provider.Model, error) {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return provider.Model{}, errors.New("modelId is required")
	}
	if c.routes.direct != nil {
		if providerID != "" && providerID != "custom" && providerID != c.CurrentModel().Provider {
			return provider.Model{}, fmt.Errorf("model provider %q is outside the configured endpoint", providerID)
		}
		if err := c.setModel(modelID); err != nil {
			return provider.Model{}, err
		}
		return c.CurrentModel(), nil
	}
	selector := modelID
	if providerID != "" && !strings.HasPrefix(selector, providerID+"/") {
		selector = providerID + "/" + selector
	}
	model, err := c.routes.registry.Resolve(selector)
	if err != nil {
		return provider.Model{}, err
	}
	if err := c.setModel(model.Selector()); err != nil {
		return provider.Model{}, err
	}
	return model, nil
}

func sameModel(a, b provider.Model) bool {
	return a.Provider == b.Provider && a.ID == b.ID
}

func (c *commandSet) ScopedModels() []provider.Model {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	return slices.Clone(c.scopedModels)
}

func (c *commandSet) ModelPreferencesEnabled() bool {
	return c.routes.direct == nil
}

func (c *commandSet) DefaultModel() (string, error) {
	preferences, err := loadModelPreferences(c.routes.home)
	if err == nil && preferences.DefaultModel != "" && c.routes.direct == nil {
		if model, resolveErr := c.routes.registry.Resolve(preferences.DefaultModel); resolveErr == nil {
			return model.Selector(), nil
		}
	}
	return preferences.DefaultModel, err
}

func (c *commandSet) SaveDefaultModel(selector string) error {
	if !c.ModelPreferencesEnabled() {
		return errors.New("saving model preferences requires a registered endpoint")
	}
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	model, err := c.resolveModelPreference(selector)
	if err != nil {
		return err
	}
	return resources.SetUserSetting(c.routes.home, defaultModelSetting, model.Selector())
}

// SaveScopedModels publishes the new rotation after the preference file is committed.
func (c *commandSet) SaveScopedModels(selectors []string) error {
	if !c.ModelPreferencesEnabled() {
		return errors.New("saving model preferences requires a registered endpoint")
	}
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	models, err := c.resolveScopedModels(selectors)
	if err != nil {
		return err
	}
	canonical := make([]string, 0, len(models))
	for _, model := range models {
		canonical = append(canonical, model.Selector())
	}
	if err := resources.SetUserSetting(c.routes.home, scopedModelsSetting, canonical); err != nil {
		return err
	}
	c.scopedModels = models
	return nil
}

func (c *commandSet) SetScopedModels(selectors []string) error {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	models, err := c.resolveScopedModels(selectors)
	if err != nil {
		return err
	}
	c.scopedModels = models
	return nil
}

func (c *commandSet) resolveScopedModels(selectors []string) ([]provider.Model, error) {
	var models []provider.Model
	for _, selector := range selectors {
		model, err := c.resolveModelPreference(selector)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(models, func(entry provider.Model) bool { return sameModel(entry, model) && entry.Thinking == model.Thinking }) {
			models = append(models, model)
		}
	}
	return models, nil
}

func (c *commandSet) resolveModelPreference(selector string) (provider.Model, error) {
	if c.routes.direct == nil {
		return c.routes.registry.Resolve(selector)
	}
	current := c.CurrentModel()
	id, effort := splitLevel(strings.TrimPrefix(selector, "custom/"))
	if id != current.ID {
		return provider.Model{}, fmt.Errorf("unknown model %q for the configured endpoint", id)
	}
	return current.WithThinking(effort)
}

func (c *commandSet) CycleModel() (*provider.Model, bool, error) {
	return c.cycleModel(false)
}

func (c *commandSet) CycleModelBackward() (*provider.Model, bool, error) {
	return c.cycleModel(true)
}

func (c *commandSet) cycleModel(backward bool) (*provider.Model, bool, error) {
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	models := c.scopedModels
	scoped := len(models) != 0
	if !scoped {
		models = c.AvailableModels()
	}
	if len(models) == 0 {
		return nil, scoped, nil
	}
	current := c.CurrentModel()
	if len(models) == 1 && sameModel(models[0], current) && (!scoped || models[0].Thinking == current.Thinking) {
		return nil, scoped, nil
	}
	index := slices.IndexFunc(models, func(entry provider.Model) bool {
		return sameModel(entry, current) && (!scoped || entry.Thinking == current.Thinking)
	})
	next := (index + 1) % len(models)
	if backward {
		next = len(models) - 1
		if index >= 0 {
			next = (index + len(models) - 1) % len(models)
		}
	}
	model := models[next]
	if err := c.applyRPCModel(model); err != nil {
		return nil, scoped, err
	}
	return &model, scoped, nil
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
	return c.applyRPCModel(model)
}

func (c *commandSet) setModel(selector string) error {
	if err := c.session.SetModel(selector); err != nil {
		return err
	}
	if c.routes != nil {
		c.routes.warming.Load().reset()
	}
	return nil
}

func (c *commandSet) applyRPCModel(model provider.Model) error {
	if c.routes.direct == nil {
		return c.setModel(model.Selector())
	}
	selector := model.ID
	if model.Thinking != provider.ThinkingDefault {
		selector += ":" + string(model.Thinking)
	}
	return c.setModel(selector)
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
	model, err := c.modelForNewSession()
	if err != nil {
		return err
	}
	return c.session.NewSessionWithModel(ctx, path, parent, model)
}

func (c *commandSet) ExpandQueuedInput(text string) (string, error) {
	if expanded, ok := c.ExpandPromptInput(text); ok {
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

// ExpandPromptInput resolves prompt templates and skills without running commands.
func (c *commandSet) ExpandPromptInput(text string) (string, bool) {
	name, slash := strings.CutPrefix(strings.TrimSpace(text), "/")
	if !slash {
		return text, false
	}
	args := ""
	if split := strings.IndexFunc(name, unicode.IsSpace); split >= 0 {
		name, args = name[:split], strings.TrimSpace(name[split:])
	}
	if slices.Contains(c.builtinCommandNames(), name) {
		return text, false
	}
	c.mu.RLock()
	res := c.res
	c.mu.RUnlock()
	if skill, ok := strings.CutPrefix(name, "skill:"); ok {
		for _, item := range res.Skills {
			if item.Name == skill {
				return item.Render(args), true
			}
		}
	}
	if expanded, ok := res.ExpandPrompt(text); ok {
		return expanded, true
	}
	return text, false
}
