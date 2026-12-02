package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/hooks"
	"github.com/tsukisic/gopi/resources"
)

// loadHooksConfig collects external command hook definitions across user settings,
// project settings (subject to project trust), and explicit --hooks-config files.
// Project-level external command hooks are strictly rejected unless res.Trusted is true.
func loadHooksConfig(res *resources.Resources, opts options) (hooks.Config, []hooks.Diagnostic, error) {
	var cfg hooks.Config
	var diags []hooks.Diagnostic

	cwd := ""
	if res != nil {
		cwd = res.CWD
	}

	// 1. User-global settings (~/.gopi/settings.json): always allowed.
	if raw, ok := userHooksRaw(res); ok {
		parsed, err := hooks.ParseConfig(raw)
		if err != nil {
			diags = append(diags, hooks.Diagnostic{Stage: "config", Name: "user-settings", Err: err})
		} else {
			cfg = cfg.Merge(parsed.ResolveBaseDir(cwd))
		}
	}

	// 2. Project-level settings (<cwd>/.gopi/settings.json): strictly trust-gated.
	if res != nil {
		if res.Trusted {
			if raw, ok := res.ProjectSettingValue("hooks"); ok {
				parsed, err := hooks.ParseConfig(raw)
				if err != nil {
					diags = append(diags, hooks.Diagnostic{Stage: "config", Name: "project-settings", Err: err})
				} else {
					cfg = cfg.Merge(parsed.ResolveBaseDir(cwd))
				}
			}
		} else {
			// Project is untrusted: never execute project-level external command hooks,
			// and emit a clear trust diagnostic if the project defines any.
			diags = append(diags, inspectUntrustedProjectHooks(res)...)
		}
	}

	// 3. Explicit CLI --hooks-config <path>: always allowed and merged on top.
	if cfgPath := strings.TrimSpace(opts.hooksConfig); cfgPath != "" {
		parsed, err := hooks.LoadConfigFile(cfgPath)
		if err != nil {
			return hooks.Config{}, diags, fmt.Errorf("load --hooks-config %q: %w", cfgPath, err)
		}
		cfg = cfg.Merge(parsed)
	}

	return cfg, diags, nil
}

func userHooksRaw(res *resources.Resources) (json.RawMessage, bool) {
	if res == nil {
		return nil, false
	}
	if raw, ok := res.UserSetting("hooks"); ok {
		return raw, true
	}
	// Fallback for manually constructed test Resources (Home == "") without project scoping.
	if res.Home == "" && !res.ProjectSetting("hooks") && res.Settings != nil {
		raw, ok := res.Settings["hooks"]
		return raw, ok
	}
	return nil, false
}

func inspectUntrustedProjectHooks(res *resources.Resources) []hooks.Diagnostic {
	if res == nil {
		return nil
	}
	var raw json.RawMessage
	if v, ok := res.ProjectSettingValue("hooks"); ok {
		raw = v
	} else if res.CWD != "" {
		projectDir := filepath.Join(res.CWD, resources.ProjectDir)
		if res.Home == "" || projectDir != res.Home {
			path := filepath.Join(projectDir, "settings.json")
			data, err := os.ReadFile(path)
			if err == nil {
				var settings map[string]json.RawMessage
				if json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), &settings) == nil {
					raw = settings["hooks"]
				}
			}
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	parsed, err := hooks.ParseConfig(raw)
	if err != nil {
		return []hooks.Diagnostic{{
			Stage: "trust",
			Name:  "project-settings",
			Err:   errors.New("project-level external command hooks rejected because project is not trusted"),
		}}
	}
	if parsed.IsEmpty() {
		return nil
	}
	var diags []hooks.Diagnostic
	emit := func(facet string, list []hooks.CommandHookConfig) {
		for _, item := range list {
			if item.Disabled || strings.TrimSpace(item.Command) == "" {
				continue
			}
			name := strings.TrimSpace(item.Name)
			if name == "" {
				name = item.Command
			}
			diags = append(diags, hooks.Diagnostic{
				Stage: "trust",
				Facet: facet,
				Name:  name,
				Err:   errors.New("project-level external command hook rejected because project is not trusted"),
			})
		}
	}
	emit("sessionStart", parsed.SessionStart)
	emit("beforePrompt", parsed.BeforePrompt)
	emit("preToolUse", parsed.PreToolUse)
	emit("postToolUse", parsed.PostToolUse)
	emit("turnEnd", parsed.TurnEnd)
	emit("subagentStop", parsed.SubagentStop)
	return diags
}
