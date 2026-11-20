package tui

import (
	"context"
	"strings"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/provider"
)

type modelHost interface {
	AvailableModels() []provider.Model
	CurrentModel() provider.Model
	SetRPCModel(string, string) (provider.Model, error)
	CycleModel() (*provider.Model, bool, error)
	CycleThinkingLevel() (provider.ThinkingLevel, error)
}

type effortHost interface {
	CurrentModel() provider.Model
	SetEffort(string) error
}

func (m *model) selectEffort(host effortHost) {
	model := host.CurrentModel()
	p := &panel{title: "Effort", keyHint: "↑/↓ navigate  Enter set effort  Esc back"}
	add := func(level provider.ThinkingLevel, label, value string) {
		if model.Thinking == level {
			p.index = len(p.items)
			label += "  [current]"
		}
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd {
			return m.setEffort(host, value)
		}})
	}
	if len(model.ThinkingLevels) == 0 {
		p.details = []string{"This model has no adjustable effort"}
	} else {
		add(provider.ThinkingDefault, "Default", "default")
		for _, level := range model.ThinkingLevels {
			add(level, string(level), string(level))
		}
	}
	m.openPanel(p)
}

func (m *model) setEffort(host effortHost, level string) tea.Cmd {
	return m.changeModel("Setting effort", "", func() error { return host.SetEffort(level) })
}

func (m *model) modelHost() modelHost {
	for _, commands := range m.commands {
		if host, ok := commands.(modelHost); ok {
			return host
		}
	}
	return nil
}

func (m *model) canSetModel() bool {
	if m.modelHost() != nil {
		return true
	}
	_, ok := m.convo.(interface{ SetModel(string) error })
	return ok
}

func (m *model) selectModel() tea.Cmd {
	if !m.canSetModel() {
		m.notice = "Conversation does not support model switching"
		return nil
	}
	if host := m.modelHost(); host != nil {
		m.openModelPicker(host)
		return nil
	}
	input := newPanelInput("Model ID")
	input.SetValue(m.currentModel)
	m.openPanel(&panel{title: "Model", input: &input})
	return nil
}

func (m *model) setModel(modelID string) tea.Cmd {
	if modelID == "" || strings.ContainsFunc(modelID, unicode.IsSpace) {
		m.notice = "Usage: /model MODEL_ID"
		return nil
	}
	if host := m.modelHost(); host != nil {
		return m.setModelFromHost(host, "", modelID)
	}
	c, ok := m.convo.(interface{ SetModel(string) error })
	if !ok {
		m.notice = "Conversation does not support model switching"
		return nil
	}
	return m.changeModel("Switching model", modelID, func() error { return c.SetModel(modelID) })
}

func (m *model) setModelFromHost(host modelHost, providerID, modelID string) tea.Cmd {
	return m.changeModel("Switching model", modelID, func() error {
		_, err := host.SetRPCModel(providerID, modelID)
		return err
	})
}

func (m *model) cycleModel(backward bool) tea.Cmd {
	host := m.modelHost()
	if host == nil {
		return nil
	}
	cycle := host.CycleModel
	if backward {
		reverse, ok := host.(interface {
			CycleModelBackward() (*provider.Model, bool, error)
		})
		if !ok {
			return nil
		}
		cycle = reverse.CycleModelBackward
	}
	return m.changeModel("Cycling model", "", func() error {
		_, _, err := cycle()
		return err
	})
}

func (m *model) cycleThinking() tea.Cmd {
	if host := m.modelHost(); host != nil {
		return m.changeModel("Cycling thinking level", "", func() error {
			_, err := host.CycleThinkingLevel()
			return err
		})
	}
	return nil
}

func (m *model) changeModel(activity, fallback string, change func() error) tea.Cmd {
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before changing models"
		return nil
	}
	m.panel = nil
	cmd := m.startOperation(activity, func(context.Context) error { return change() })
	m.op.modelChange, m.op.modelFallback = true, fallback
	return cmd
}

func (m *model) updateCurrentModel(fallback string) {
	if h := m.modelHost(); h != nil {
		selected := h.CurrentModel()
		m.contextWindow = selected.ContextWindow
		m.thinkingLevel = string(selected.Thinking)
		if m.thinkingLevel == "" && len(selected.ThinkingLevels) > 1 {
			m.thinkingLevel = "default"
		}
	}
	if c, ok := m.convo.(interface{ Model() string }); ok {
		m.currentModel = c.Model()
	} else if host := m.modelHost(); host != nil {
		m.currentModel = host.CurrentModel().Selector()
	} else if fallback != "" {
		m.currentModel = fallback
	}
}
