package tui

import (
	"context"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/provider"
)

const modelPickerRows = 6

type modelPreferencesHost interface {
	ModelPreferencesEnabled() bool
	DefaultModel() (string, error)
	SaveDefaultModel(string) error
	ScopedModels() []provider.Model
	SaveScopedModels([]string) error
}

type modelPicker struct {
	panel     *panel
	models    []provider.Model
	current   string
	defaultID string
	rotation  []string
	draft     []string
	edit      bool
	canSave   bool
}

func (m *model) openModelPicker(host modelHost) {
	current := host.CurrentModel()
	p := &modelPicker{
		panel:   newSearchPanel("Model", "Search models", "No matching models"),
		current: current.Selector(),
	}
	p.panel.anchored = true
	preferences, hasPreferences := host.(modelPreferencesHost)
	catalog := host.AvailableModels()
	var scoped []provider.Model
	if hasPreferences {
		p.canSave = preferences.ModelPreferencesEnabled()
		if p.canSave {
			defaultID, err := preferences.DefaultModel()
			if err != nil {
				m.notice = err.Error()
			}
			p.defaultID = defaultID
		}
		scoped = preferences.ScopedModels()
		for _, model := range scoped {
			p.rotation = append(p.rotation, model.Selector())
		}
	}
	p.models = modelPickerList(current, p.defaultID, scoped, catalog)
	p.panel.filter = func(query string) []panelItem {
		var items []panelItem
		for _, model := range p.models {
			selector := model.Selector()
			if !matchesPicker(query, model.Provider+"/"+model.ID+" "+model.Name+" "+strings.Join(model.Aliases, " ")) {
				continue
			}
			items = append(items, panelItem{label: singleLine(p.label(model)), text: selector, action: func() tea.Cmd {
				if p.edit {
					p.toggle(selector)
					return nil
				}
				modelID := selector
				if !p.canSave {
					modelID = strings.TrimPrefix(selector, model.Provider+"/")
				}
				return m.setModelFromHost(host, model.Provider, modelID)
			}})
		}
		return items
	}
	p.panel.key = func(key string) (tea.Cmd, bool) {
		if key == "ctrl+t" {
			p.cycleEffort()
			return nil, true
		}
		if !p.canSave {
			return nil, false
		}
		switch key {
		case "tab":
			if !p.edit {
				p.edit = true
				p.draft = slices.Clone(p.rotation)
				p.panel.back = func() {
					p.finishRotation()
					m.openPanel(p.panel)
				}
				p.refresh(p.focused())
			}
			return nil, true
		case "space":
			if p.edit {
				p.toggle(p.focused())
				return nil, true
			}
		case "ctrl+s":
			if p.edit {
				draft := slices.Clone(p.draft)
				return m.saveModelPreference(p, "Saving rotation", func() error {
					return preferences.SaveScopedModels(draft)
				}, func() {
					p.rotation = draft
					p.finishRotation()
					m.notice = "Saved model rotation"
				}), true
			}
			if selector := p.focused(); selector != "" {
				return m.saveModelPreference(p, "Saving default model", func() error {
					return preferences.SaveDefaultModel(selector)
				}, func() {
					p.defaultID = selector
					p.refresh(p.focused())
					m.notice = "Saved default model for new sessions"
				}), true
			}
			return nil, true
		}
		return nil, false
	}
	p.refresh(p.current)
	m.openPanel(p.panel)
}

func modelPickerList(current provider.Model, defaultID string, scoped, catalog []provider.Model) []provider.Model {
	var models []provider.Model
	seen := make(map[string]bool)
	add := func(model provider.Model) {
		if selector := model.Selector(); model.ID != "" && !seen[selector] {
			seen[selector] = true
			models = append(models, model)
		}
	}
	add(current)
	if defaultID != "" && !seen[defaultID] {
		for _, model := range catalog {
			if model.Selector() == defaultID {
				add(model)
				break
			}
			id := model.Provider + "/" + model.ID
			if level, ok := strings.CutPrefix(defaultID, id+":"); ok && slices.Contains(model.ThinkingLevels, provider.ThinkingLevel(level)) {
				model.Thinking = provider.ThinkingLevel(level)
				add(model)
				break
			}
		}
	}
	for _, model := range scoped {
		add(model)
	}
	for _, model := range catalog {
		add(model)
	}
	return models
}

func (p *modelPicker) label(model provider.Model) string {
	selector := model.Selector()
	window := "? tokens"
	if model.ContextWindow > 0 {
		window = fmt.Sprintf("%d tokens", model.ContextWindow)
	}
	level := string(model.Thinking)
	if level == "" {
		level = "provider default"
		if len(model.ThinkingLevels) == 0 || len(model.ThinkingLevels) == 1 && model.ThinkingLevels[0] == provider.ThinkingOff {
			level = "off"
		}
	}
	label := model.Provider + "/" + model.ID + "  " + window + "  " + level
	var tags []string
	if selector == p.current {
		tags = append(tags, "current")
	}
	if selector == p.defaultID {
		tags = append(tags, "default")
	}
	if p.edit {
		check := "[ ]"
		if slices.Contains(p.draft, selector) {
			check = "[x]"
		}
		label = check + " " + label
	} else if slices.Contains(p.rotation, selector) {
		tags = append(tags, "rotation")
	}
	if len(tags) != 0 {
		label += "  [" + strings.Join(tags, ", ") + "]"
	}
	return label
}

func (p *modelPicker) focused() string {
	if len(p.panel.items) == 0 {
		return ""
	}
	return p.panel.items[p.panel.index].text
}

func (p *modelPicker) refresh(selected string) {
	panel := p.panel
	panel.items = panel.filter(panel.input.Value())
	panel.index = max(0, slices.IndexFunc(panel.items, func(item panelItem) bool { return item.text == selected }))
	panel.setHeight(panel.height + panel.headingHeight())
	if !p.canSave {
		panel.keyHint = "Enter switch  Ctrl+T effort  Esc back"
		return
	}
	if p.edit {
		panel.title = fmt.Sprintf("Model rotation  %d selected", len(p.draft))
		panel.keyHint = "Space/Enter toggle  Ctrl+T effort  Ctrl+S save  Esc cancel"
		return
	}
	rotation := "all"
	if len(p.rotation) != 0 {
		rotation = fmt.Sprint(len(p.rotation))
	}
	panel.title = "Model  Rotation: " + rotation
	if p.defaultID == "" {
		panel.title += "  Default: automatic"
	} else if !slices.ContainsFunc(p.models, func(model provider.Model) bool { return model.Selector() == p.defaultID }) {
		panel.title += "  Default unavailable: " + singleLine(p.defaultID)
	}
	panel.keyHint = "Enter switch  Ctrl+T effort  Ctrl+S default  Tab rotation  Esc back"
}

func (p *modelPicker) toggle(selector string) {
	if selector == "" {
		return
	}
	if i := slices.Index(p.draft, selector); i >= 0 {
		p.draft = slices.Delete(p.draft, i, i+1)
	} else {
		p.draft = append(p.draft, selector)
	}
	p.refresh(selector)
}

func (p *modelPicker) finishRotation() {
	p.edit = false
	p.draft = nil
	p.panel.back = nil
	p.refresh(p.focused())
}

func (p *modelPicker) cycleEffort() {
	selected := p.focused()
	i := slices.IndexFunc(p.models, func(model provider.Model) bool { return model.Selector() == selected })
	if i < 0 {
		return
	}
	model := p.models[i]
	levels := model.ThinkingLevels
	if len(levels) <= 1 {
		return
	}
	model.Thinking = levels[(slices.Index(levels, model.Thinking)+1)%len(levels)]
	next := model.Selector()
	if !slices.ContainsFunc(p.models, func(model provider.Model) bool { return model.Selector() == next }) {
		p.models = slices.Insert(p.models, i+1, model)
	}
	p.refresh(next)
}

func (m *model) saveModelPreference(p *modelPicker, activity string, write func() error, saved func()) tea.Cmd {
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before saving models"
		return nil
	}
	cmd := m.startOperation(activity, func(context.Context) error { return write() })
	m.op.whenDone = func(err error) {
		if err == nil && m.panel == p.panel {
			saved()
		}
	}
	return cmd
}
