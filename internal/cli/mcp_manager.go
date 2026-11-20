package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/mcptools"
	"github.com/tsukisic/gopi/resources"
)

func (c *commandSet) MCPServers() mcptools.ServerList {
	if c.mcpHost == nil {
		return mcptools.ServerList{}
	}
	return c.mcpHost.mcpServers()
}

func (c *commandSet) MCPAction(ctx context.Context, server mcptools.ServerStatus, action string, exposure mcptools.Exposure) error {
	return c.mcpHost.mcpAction(ctx, server.Name, server.Source, action, exposure)
}

func (h *toolHost) mcpServers() mcptools.ServerList {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.current == nil || h.current.mcp == nil {
		return mcptools.ServerList{}
	}
	status := h.current.mcp.Status()
	for index := range status.Servers {
		s := &status.Servers[index]
		s.Scope = h.mcpScope(s.Source)
	}
	return status
}

func (h *toolHost) mcpStatusText() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.current == nil || h.current.mcp == nil {
		return "No MCP servers"
	}
	var lines []string
	for _, info := range h.current.mcp.Catalog() {
		lines = append(lines, fmt.Sprintf("%s  %s", info.Name, info.Exposure))
	}
	if len(lines) == 0 {
		return "No MCP tools"
	}
	return strings.Join(lines, "\n")
}

func (h *toolHost) mcpScope(source string) string {
	switch source {
	case filepath.Join(h.home, "mcp.json"):
		return "user"
	case filepath.Join(h.cwd, resources.ProjectDir, "mcp.json"):
		return "project"
	default:
		return "extension"
	}
}

func (h *toolHost) mcpAction(ctx context.Context, name, source, action string, exposure mcptools.Exposure) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.updateCtx, cancel)
	defer stop()

	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.current
	if h.closed || g == nil || g.mcp == nil {
		return errors.New("MCP is unavailable in this session")
	}
	list := g.mcp.Status().Servers
	index := slices.IndexFunc(list, func(s mcptools.ServerStatus) bool { return s.Name == name })
	if index < 0 {
		return fmt.Errorf("%w: server %q", mcptools.ErrUnknown, name)
	}
	server := list[index]
	if source != "" && source != server.Source {
		return fmt.Errorf("MCP server %q changed source. Reopen the manager", name)
	}
	scope := h.mcpScope(server.Source)
	if scope == "project" && !g.base.Trusted {
		return resources.ErrUntrusted
	}
	switch action {
	case "reconnect":
	case "login":
		duration, _ := mcpLoginTimeout("")
		loginCtx, cancel := context.WithTimeout(ctx, duration)
		defer cancel()
		if err := g.mcp.Login(loginCtx, name, openMCPBrowser); err != nil {
			return err
		}
	case "enable", "disable", "exposure":
		if scope == "extension" {
			return fmt.Errorf("MCP server %q is configured by its extension", name)
		}
		editor := mcptools.ConfigEditor{CWD: h.cwd, Home: h.home, Trusted: g.base.Trusted}
		project := scope == "project"
		var err error
		if action == "exposure" {
			err = editor.SetExposure(ctx, project, name, exposure, "")
		} else {
			err = editor.SetEnabled(ctx, project, name, action == "enable")
		}
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown MCP action %q", action)
	}
	return g.mcp.Reconnect(ctx, name, func() error { return g.refreshMCP(true) })
}

func (c *commandSet) runMCPSlash(ctx context.Context, args string, res *resources.Resources) (string, error) {
	var out strings.Builder
	fields, err := splitMCPArgs(args)
	if err != nil {
		return "", err
	}
	switch {
	case len(fields) == 0:
		if c.mcpHost == nil {
			return "No MCP servers", nil
		}
		return c.mcpHost.mcpStatusText(), nil
	case fields[0] == "reconnect":
		if len(fields) != 2 {
			return "", errors.New("usage: /mcp reconnect NAME")
		}
		if c.mcpHost == nil {
			return "", errors.New("MCP is unavailable in this session")
		}
		err := c.mcpHost.mcpAction(ctx, fields[1], "", "reconnect", "")
		if err != nil {
			return "", err
		}
		return "Updated MCP server " + fields[1], nil
	default:
		err := mcpSlash(ctx, args, res.CWD, res.Home, res.Trusted, &out, c.reload)
		switch fields[0] {
		case "help", "--help", "-h":
			out.WriteString("  /mcp reconnect NAME\n  /mcp reload\n")
		}
		return out.String(), err
	}
}
