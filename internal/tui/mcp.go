package tui

import (
	"context"
	"fmt"
	"slices"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/mcptools"
)

type mcpManagerHost interface {
	MCPServers() mcptools.ServerList
	MCPAction(context.Context, mcptools.ServerStatus, string, mcptools.Exposure) error
}

type mcpPanelTick struct {
	panel   *panel
	refresh func() tea.Cmd
}

type mcpActionDone struct {
	host   mcpManagerHost
	server string
	err    error
}

const mcpSelectHint = "↑/↓ navigate  Enter select  r refresh  Esc back"

func (m *model) refreshMCPPanel(p *panel, refresh func() tea.Cmd, connecting bool) tea.Cmd {
	p.key = func(key string) (tea.Cmd, bool) {
		if key == "r" {
			return refresh(), true
		}
		return nil, false
	}
	m.openPanel(p)
	if connecting {
		return tea.Tick(time.Second, func(time.Time) tea.Msg {
			return mcpPanelTick{panel: p, refresh: refresh}
		})
	}
	return nil
}

func (m *model) showMCPServers(host mcpManagerHost, selected string) tea.Cmd {
	list := host.MCPServers()
	p := &panel{title: "MCP servers", keyHint: mcpSelectHint}
	if len(list.Servers) == 0 {
		p.details = []string{"No MCP servers configured for this session."}
	}
	for _, failure := range list.Errors {
		p.items = append(p.items, panelItem{label: "View configuration error", action: func() tea.Cmd {
			m.showMCPError("MCP configuration", failure, func() { m.openPanel(p) })
			return nil
		}})
	}
	connecting := false
	for _, server := range list.Servers {
		if server.Name == selected {
			p.index = len(p.items)
		}
		connecting = connecting || server.State == "connecting"
		label := fmt.Sprintf("%s  [%s]  %s", server.Name, server.State, server.Scope)
		p.items = append(p.items, panelItem{label: singleLine(label), text: server.Name, action: func() tea.Cmd {
			return m.showMCPServer(host, server.Name)
		}})
	}
	return m.refreshMCPPanel(p, func() tea.Cmd {
		if len(p.items) > 0 {
			selected = p.items[p.index].text
		}
		return m.showMCPServers(host, selected)
	}, connecting)
}

func (m *model) showMCPServer(host mcpManagerHost, name string) tea.Cmd {
	list := host.MCPServers()
	index := slices.IndexFunc(list.Servers, func(s mcptools.ServerStatus) bool { return s.Name == name })
	if index < 0 {
		return m.showMCPServers(host, name)
	}
	server := list.Servers[index]
	back := func() { m.showMCPServers(host, name) }
	p := &panel{
		title: singleLine("MCP: " + name), back: back, keyHint: mcpSelectHint,
		details: []string{
			singleLine(fmt.Sprintf("%s  %s  %s  %d tools", server.State, server.Transport, server.Exposure, len(server.Tools))),
			singleLine(server.Source),
		},
	}
	if server.Error != "" {
		p.items = append(p.items, panelItem{label: "View failure", action: func() tea.Cmd {
			m.showMCPError(p.title, server.Error, func() { m.openPanel(p) })
			return nil
		}})
	}
	add := func(label, action string) {
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd {
			return m.runMCPAction(host, server, action, "")
		}})
	}
	if server.Enabled && server.State != "offline" {
		add("Reconnect", "reconnect")
	}
	if server.CanLogin && server.State != "offline" {
		add("Sign in", "login")
	}
	if server.Scope != "extension" {
		if server.Enabled {
			add("Disable", "disable")
		} else {
			add("Enable", "enable")
		}
		if server.State != "invalid" {
			p.items = append(p.items, panelItem{label: "Change exposure", action: func() tea.Cmd {
				m.showMCPExposure(host, server, p)
				return nil
			}})
		}
	}
	return m.refreshMCPPanel(p, func() tea.Cmd { return m.showMCPServer(host, name) }, server.State == "connecting")
}

func (m *model) showMCPError(title, failure string, back func()) {
	p := &panel{title: title + " / failure", back: back}
	for _, line := range wrapText(failure, m.width-2, m.colors.failure) {
		p.items = append(p.items, panelItem{label: line})
	}
	m.openPanel(p)
}

func (m *model) showMCPExposure(host mcpManagerHost, server mcptools.ServerStatus, previous *panel) {
	p := &panel{title: "Exposure: " + singleLine(server.Name), back: func() { m.openPanel(previous) }, keyHint: "↑/↓ navigate  Enter select  Esc back"}
	for _, exposure := range []mcptools.Exposure{mcptools.Direct, mcptools.Deferred, mcptools.Codemode, mcptools.Hidden} {
		label := string(exposure)
		if exposure == server.Exposure {
			p.index = len(p.items)
			label += " [current]"
		}
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd {
			return m.runMCPAction(host, server, "exposure", exposure)
		}})
	}
	m.openPanel(p)
}

func (m *model) runMCPAction(host mcpManagerHost, server mcptools.ServerStatus, action string, exposure mcptools.Exposure) tea.Cmd {
	ctx, cancel := context.WithCancel(m.ctx)
	m.hostCancel = cancel
	m.notice = ""
	p := &panel{title: "MCP: " + singleLine(server.Name), details: []string{"Running " + action + "…"}, keyHint: "Esc cancel"}
	p.back = func() {
		cancel()
		p.details[0] = "Canceling…"
		m.openPanel(p)
	}
	m.openPanel(p)
	return func() tea.Msg {
		err := host.MCPAction(ctx, server, action, exposure)
		m.inbox.post(mcpActionDone{host: host, server: server.Name, err: err})
		return nil
	}
}

func (m *model) finishMCPAction(result mcpActionDone) tea.Cmd {
	m.hostCancel()
	m.hostCancel = nil
	if result.err != nil {
		m.notice = errorNotice(result.err, true)
	}
	return m.showMCPServer(result.host, result.server)
}
