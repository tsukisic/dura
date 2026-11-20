package tui

import (
	"context"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/resources"
)

type skillSettings interface {
	SkillAutocomplete() (enabled, projectOverride bool)
	SetSkillAutocomplete(context.Context, bool) error
	SkillConfig() []resources.ConfigResource
	SetSkillEnabled(context.Context, resources.ConfigResource, bool) error
}

func (m *model) addSkillSettings(p *panel) {
	for _, host := range m.commands {
		settings, ok := host.(skillSettings)
		if !ok {
			continue
		}
		p.items = append(p.items, panelItem{label: "Skills", action: func() tea.Cmd {
			m.showSkills(settings, 0)
			return nil
		}})
		return
	}
}

func (m *model) showSkills(settings skillSettings, index int) {
	p := &panel{title: "Skills", back: m.showSettings, keyHint: "↑/↓ navigate  Enter toggle  Esc back"}
	const autocomplete = "Skill command autocomplete"
	enabled, projectOverride := settings.SkillAutocomplete()
	item := panelItem{label: settingLabel(autocomplete, enabled)}
	if projectOverride {
		item.label += "  (project setting)"
	} else {
		item.action = func() tea.Cmd {
			return m.changeSkillSetting(p, settings, func(ctx context.Context) error {
				return settings.SetSkillAutocomplete(ctx, !enabled)
			})
		}
	}
	p.items = append(p.items, item)
	skills := settings.SkillConfig()
	if len(skills) == 0 {
		p.items = append(p.items, panelItem{label: "No skills discovered"})
	}
	for _, skill := range skills {
		label := settingLabel(singleLine(skill.Name), skill.Enabled) + "  " + singleLine(skill.Path)
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd {
			return m.changeSkillSetting(p, settings, func(ctx context.Context) error {
				return settings.SetSkillEnabled(ctx, skill, !skill.Enabled)
			})
		}})
	}
	p.index = min(index, len(p.items)-1)
	m.openPanel(p)
}

func (m *model) changeSkillSetting(p *panel, settings skillSettings, change func(context.Context) error) tea.Cmd {
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before saving skills"
		return nil
	}
	cmd := m.startOperation("Saving skills", change)
	m.op.whenDone = func(err error) {
		if err == nil && m.panel == p {
			m.showSkills(settings, p.index)
		}
	}
	return cmd
}
