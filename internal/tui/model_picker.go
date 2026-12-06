package tui

import (
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/dura/provider"
)

const modelPickerRows = 6

type modelPicker struct {
	panel   *panel
	models  []provider.Model
	current string
}

func (m *model) openModelPicker(host modelHost) {
	current := host.CurrentModel()
	p := &modelPicker{
		panel:   newSearchPanel("Model", "Search models", "No matching models"),
		current: current.Selector(),
	}
	p.panel.anchored = true
	p.models = modelPickerList(current, host.AvailableModels())
	p.panel.keyHint = "Enter switch  Ctrl+T effort  Esc back"
	p.panel.filter = func(query string) []panelItem {
		var items []panelItem
		for _, model := range p.models {
			selector := model.Selector()
			if !matchesPicker(query, model.Provider+"/"+model.ID+" "+model.Name+" "+strings.Join(model.Aliases, " ")) {
				continue
			}
			items = append(items, panelItem{label: singleLine(p.label(model)), text: selector, action: func() tea.Cmd {
				return m.setModelFromHost(host, model.Provider, selector)
			}})
		}
		return items
	}
	p.panel.key = func(key string) (tea.Cmd, bool) {
		if key == "ctrl+t" {
			p.cycleEffort()
			return nil, true
		}
		return nil, false
	}
	p.refresh(p.current)
	m.openPanel(p.panel)
}

func modelPickerList(current provider.Model, catalog []provider.Model) []provider.Model {
	var models []provider.Model
	seen := make(map[string]bool)
	add := func(model provider.Model) {
		if selector := model.Selector(); model.ID != "" && !seen[selector] {
			seen[selector] = true
			models = append(models, model)
		}
	}
	add(current)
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
	if selector == p.current {
		label += "  [current]"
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
