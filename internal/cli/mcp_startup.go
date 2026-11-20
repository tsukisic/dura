package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/mcptools"
	"github.com/tsukisic/gopi/sdk"
)

const mcpStartupWait = 10 * time.Second

func (g *toolGroup) startMCP(ctx context.Context) {
	if g.startup == nil {
		return
	}
	ctx, g.stopMCP = context.WithCancel(ctx)
	g.mcpDone = make(chan struct{})
	go func() {
		defer close(g.mcpDone)
		g.startup.Run(ctx, func() error { return g.refreshMCP(false) })
	}()
}

func (g *toolGroup) waitForMCP(ctx context.Context, report func(string, string), wait time.Duration) error {
	if g == nil || g.startup == nil {
		return nil
	}
	g.mu.Lock()
	waited := g.startupWaited || !g.active
	g.mu.Unlock()
	if waited {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	err := g.startup.Wait(waitCtx, mcptools.Direct, "", g.startupNames)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	g.mu.Lock()
	g.startupWaited = true
	g.mu.Unlock()
	if errors.Is(err, context.DeadlineExceeded) {
		report("MCP servers are still connecting. Their tools become available once connected.", "info")
	}
	return nil
}

func (h *toolHost) reportMCP(message, level string) {
	if h.commands.interactive && h.ui != nil {
		_, _ = h.ui.Submit(h.updateCtx, sdk.UIRequest{Method: sdk.UINotify, Message: message, NotifyType: level})
		return
	}
	_, _ = io.WriteString(h.stderr, message+"\n")
}

type synchronizedWriter struct {
	mu sync.Mutex
	io.Writer
}

func (w *synchronizedWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Writer.Write(data)
}

// The outer Codemode tool keeps its nested recovery contract. The per-call
// catalog includes servers discovered after this tool was declared.
type waitingCodemode struct {
	agent.Tool
	startup *mcptools.Startup
	build   func() (agent.Tool, error)
	version string
}

func (t waitingCodemode) DurableNestedEffects() bool { return true }

func (t waitingCodemode) DurableToolVersion() string { return t.version }

func (t waitingCodemode) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	var input struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(args, &input); err != nil {
		return nil, err
	}
	if err := t.startup.WaitForScript(ctx, input.Code); err != nil {
		return nil, err
	}
	tool, err := t.build()
	if err != nil {
		return nil, err
	}
	return tool.Execute(ctx, args, update)
}

func (g *toolGroup) describeMCPDiscovery(mounted map[string]bool, catalog []mcptools.ToolInfo) (string, string) {
	var lines []string
	unreachable := false
	add := func(namespace string, exposure mcptools.Exposure, description string) {
		entry := "codemode"
		if exposure == mcptools.Deferred && mounted["tool_search"] {
			entry = "tool_search"
		}
		if !mounted[entry] {
			unreachable = true
			return
		}
		line := fmt.Sprintf("- %s via %s", namespace, entry)
		if description != "" {
			line += ": " + description
		}
		lines = append(lines, line)
	}
	if g.startup != nil {
		for _, server := range g.startup.IndirectServers() {
			add(server.Namespace, server.Exposure, server.Description)
		}
	}
	for _, info := range catalog {
		if (info.Exposure == mcptools.Codemode || info.Exposure == mcptools.Deferred) && !mounted[info.Name] {
			add("mcp__"+strings.ReplaceAll(info.Server, "-", "_"), info.Exposure, info.ServerDescription)
		}
	}
	warning := ""
	if unreachable {
		warning = "Some MCP tools require codemode or tool_search. Enable the discovery tool for their configured exposure."
	}
	if len(lines) == 0 {
		return "", warning
	}
	slices.Sort(lines)
	return "\n\nMCP tool discovery:\n" + strings.Join(slices.Compact(lines), "\n"), warning
}
