package cli

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/mcptools"
	"github.com/tsukisic/gopi/resources"
)

func TestMCPManagerUsesApprovedEffectiveConfiguration(t *testing.T) {
	cwd, home := t.TempDir(), t.TempDir()
	config := filepath.Join(home, "mcp.json")
	project := filepath.Join(cwd, resources.ProjectDir)
	if err := os.MkdirAll(project, 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, config, map[string]any{"mcpServers": map[string]any{
		"known": map[string]any{"command": filepath.Join(cwd, "user-fixture"), "enabled": false},
	}})
	writeResourceJSON(t, filepath.Join(project, "mcp.json"), map[string]any{"mcpServers": map[string]any{
		"known":   map[string]any{"command": filepath.Join(cwd, "project-fixture")},
		"project": map[string]any{"url": "http://localhost:1"},
	}})
	ctx := t.Context()
	startup, err := mcptools.PrepareStartup(cwd, home, []string{config}, nil, mcptools.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer startup.Manager.Close()
	refreshes := 0
	host := &toolHost{
		cwd: cwd, home: home, updateCtx: ctx,
		current: &toolGroup{
			base: &resources.Resources{CWD: cwd, Home: home},
			mcp:  startup.Manager,
			refreshMCP: func(bool) error {
				refreshes++
				return nil
			},
		},
	}
	cmds := &commandSet{mcpHost: host, res: host.current.base}
	list := cmds.MCPServers().Servers
	if len(list) != 1 || list[0].Name != "known" || list[0].Scope != "user" || list[0].State != "disabled" {
		t.Fatalf("untrusted inventory: %+v", list)
	}
	if _, err := cmds.Run(ctx, "mcp", "reconnect project"); !errors.Is(err, mcptools.ErrUnknown) {
		t.Fatalf("untrusted project reconnect: %v", err)
	}
	if err := cmds.MCPAction(ctx, list[0], "exposure", mcptools.Hidden); err != nil {
		t.Fatal(err)
	}
	if status := cmds.MCPServers().Servers[0]; status.Enabled || status.Exposure != mcptools.Hidden {
		t.Fatalf("updated user status: %+v", status)
	}
	if err := cmds.MCPAction(ctx, list[0], "enable", ""); err == nil {
		t.Fatal("expected user fixture to fail to launch")
	}
	status := cmds.MCPServers().Servers[0]
	if status.State != "error" || status.Transport != "stdio" ||
		status.Exposure != mcptools.Hidden {
		t.Fatalf("enabled fixture status: %+v", status)
	}
	if refreshes != 2 {
		t.Fatalf("selected operations refreshed %d catalogs", refreshes)
	}
	if got, err := cmds.Run(ctx, "mcp", ""); err != nil || got != "No MCP tools" {
		t.Fatalf("bare text command: %q, %v", got, err)
	}
}
