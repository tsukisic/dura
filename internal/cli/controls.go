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

// lockModelControl acquires the host lock before the model-control lock. Every
// path that reads host runtime state while switching models must use this same
// order to avoid deadlocking against project/session switches.
func (c *commandSet) lockModelControl() func() {
	if c.host != nil {
		c.host.mu.Lock()
	}
	c.modelControlMu.Lock()
	return func() {
		c.modelControlMu.Unlock()
		if c.host != nil {
			c.host.mu.Unlock()
		}
	}
}

// syncTreeModelLocked pushes the active session model and provider into the
// subagent TreeManager. Callers hold the locks acquired by lockModelControl.
func (c *commandSet) syncTreeModelLocked() {
	if c == nil || c.host == nil || c.session == nil || c.routes == nil {
		return
	}
	mgr := c.host.treeMgr
	if c.host.runtime != nil && c.host.runtime.treeMgr != nil {
		mgr = c.host.runtime.treeMgr
	}
	if mgr == nil {
		return
	}
	mgr.UpdateConfig(c.routes.execution(), c.session.Model(), "", nil)
}

// syncTreeModel syncs the active session's model into the subagent
// TreeManager without holding host.mu/modelControlMu across any durable
// session mutation.
func (c *commandSet) syncTreeModel() {
	unlock := c.lockModelControl()
	defer unlock()
	c.syncTreeModelLocked()
}

func (c *commandSet) SetRPCModel(providerID, modelID string) (provider.Model, error) {
	unlock := c.lockModelControl()
	defer unlock()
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
	c.syncTreeModelLocked()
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
	unlock := c.lockModelControl()
	defer unlock()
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
		unlock := c.lockModelControl()
		defer unlock()
		return c.applyThinking(provider.ThinkingDefault)
	}
	return c.SetThinkingLevel(value)
}

func (c *commandSet) CycleThinkingLevel() (provider.ThinkingLevel, error) {
	unlock := c.lockModelControl()
	defer unlock()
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

// applyThinking requires the locks acquired by lockModelControl.
func (c *commandSet) applyThinking(level provider.ThinkingLevel) error {
	model := c.CurrentModel()
	if level == provider.ThinkingOff && len(model.ThinkingLevels) == 0 {
		return nil
	}
	model, err := model.WithThinking(level)
	if err != nil {
		return err
	}
	if err := c.session.SetModel(model.Selector()); err != nil {
		return err
	}
	c.syncTreeModelLocked()
	return nil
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
	unlock := c.lockModelControl()
	model, err := c.routes.registry.Load().Resolve(c.session.Model())
	unlock()
	if err != nil {
		return err
	}
	if err := c.session.NewSessionWithModel(ctx, path, parent, model.Selector()); err != nil {
		return err
	}
	c.syncTreeModel()
	return nil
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
