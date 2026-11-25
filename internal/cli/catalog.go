package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/resources"
)

func splitSelection(text string) []string {
	var names []string
	for _, name := range strings.Split(text, ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	return names
}

func prepareTools(opts options, res *resources.Resources) ([]agent.Tool, error) {
	if opts.noTools {
		return nil, nil
	}
	var candidates []agent.Tool
	var defaults []string
	if !opts.noBuiltins {
		builtins, err := codingtools.New(res.CWD, []string{"read", "bash", "edit", "write", "grep", "find", "ls"})
		if err != nil {
			return nil, err
		}
		candidates = builtins
		defaults = []string{"read", "bash", "edit", "write"}
	}
	selection, err := toolSelection(opts, res)
	if err != nil {
		return nil, err
	}
	if selection == nil && !opts.toolsExplicit {
		selection = defaults
	}

	names, err := selectNames(candidates, defaults, selection, splitSelection(opts.excludeTools))
	if err != nil {
		return nil, err
	}
	var tools []agent.Tool
	for _, tool := range candidates {
		name := tool.Spec().Name
		if names[name] {
			tools = append(tools, tool)
		}
	}
	return tools, nil
}

func toolSelection(opts options, res *resources.Resources) ([]string, error) {
	if !opts.toolsExplicit {
		if raw, ok := res.Settings["defaultTools"]; ok {
			var configured []string
			if err := json.Unmarshal(raw, &configured); err != nil {
				return nil, fmt.Errorf("defaultTools: %w", err)
			}
			if configured != nil {
				return configured, nil
			}
		}
		return nil, nil
	}
	return splitSelection(opts.tools), nil
}

func selectNames(tools []agent.Tool, defaults, selection, exclusions []string) (map[string]bool, error) {
	selected := make(map[string]bool)
	changes := len(selection) > 0 && (strings.HasPrefix(selection[0], "+") || strings.HasPrefix(selection[0], "-"))
	if changes {
		for _, name := range defaults {
			selected[name] = true
		}
	}
	for _, p := range selection {
		change := strings.HasPrefix(p, "+") || strings.HasPrefix(p, "-")
		if change != changes {
			return nil, errors.New("use either a tool allowlist or +/- changes")
		}
		enable := !strings.HasPrefix(p, "-")
		if change {
			p = p[1:]
		}
		matched := false
		for _, tool := range tools {
			name := tool.Spec().Name
			ok, err := path.Match(p, name)
			if err != nil {
				return nil, fmt.Errorf("invalid tool pattern %q: %w", p, err)
			}
			if ok {
				selected[name] = enable
				matched = true
			}
		}
		if !matched && !strings.ContainsAny(p, "*?[") {
			return nil, fmt.Errorf("unknown tool %q", p)
		}
	}
	for name := range selected {
		for _, p := range exclusions {
			if ok, _ := path.Match(p, name); ok {
				delete(selected, name)
				break
			}
		}
	}
	return selected, nil
}
