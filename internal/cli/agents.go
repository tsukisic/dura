package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"

	"github.com/tsukisic/gopi/orchestrate"
)

func agentsCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("gopi agents", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		sessionPath string
		agentID     string
		asJSON      bool
	)
	fs.StringVar(&sessionPath, "session", "", "path to durable SQLite session database")
	fs.StringVar(&agentID, "id", "", "optional subagent ID to inspect")
	fs.BoolVar(&asJSON, "json", false, "output subagent tree as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(sessionPath) == "" {
		return errors.New("gopi agents requires --session <db>")
	}
	agents, err := orchestrate.InspectTree(ctx, sessionPath, strings.TrimSpace(agentID))
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(agents)
	}
	return orchestrate.FormatTree(out, agents)
}

func (h *toolHost) agentsCommand(ctx context.Context, args string) (string, error) {
	filterID := strings.TrimSpace(args)
	var (
		agents []orchestrate.AgentInspection
		err    error
	)
	if h.target != nil && h.target.Path() != "" {
		agents, err = orchestrate.InspectTree(ctx, h.target.Path(), filterID)
	} else {
		h.mu.Lock()
		mgr := h.treeMgr
		if mgr == nil && h.runtime != nil {
			mgr = h.runtime.treeMgr
		}
		h.mu.Unlock()
		if mgr == nil {
			return "no subagents recorded in this session", nil
		}
		agents, err = mgr.Inspect(ctx, filterID)
	}
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := orchestrate.FormatTree(&buf, agents); err != nil {
		return "", err
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}
