package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/tui"
	"github.com/tsukisic/gopi/workspace"
)

func (h *toolHost) openProjectSession(ctx context.Context, path, cwd string) error {
	return h.commands.session.SwitchConfigured(ctx, path, cwd, func(ctx context.Context, apply workspace.SwitchExecution) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if cwd == h.cwd {
			_, err := apply("", nil, "", nil)
			return err
		}
		options := h.options
		options.sessionTrust = trustUnresolved
		trust, ask, err := options.resolveProjectTrust(cwd, h.home)
		if err != nil {
			return err
		}
		if ask && h.commands.interactive && h.ui != nil {
			trust, err = askSessionTrust(ctx, h.ui, cwd, h.home)
			if err != nil {
				return err
			}
		}
		options.sessionTrust = trust
		base, err := options.loadResources(cwd, h.home)
		if err != nil {
			return err
		}
		if err := errors.Join(base.Diagnostics...); err != nil {
			return err
		}
		if options.endpoint == "" {
			// Model overrides apply to the launch project's routes.
			options.model, options.providerName, options.thinking = "", "", ""
			options.api, options.apiKey, options.deepSeekThinking = "", "", false
		}
		routes, model, err := modelSetup(ctx, options, cwd, h.home, h.stderr)
		if err != nil {
			return err
		}
		if model == "" {
			model, err = savedModelOrError(ctx, path, true, options, routes.registry.Load())
			if err != nil {
				return err
			}
		}
		return h.installExecution(ctx, base, routes, trust, model, apply)
	})
}

func askSessionTrust(ctx context.Context, ui *tui.UI, cwd, home string) (projectTrust, error) {
	const (
		deny   = "Open with project resources disabled"
		once   = "Trust for this session"
		always = "Trust this folder"
		parent = "Trust parent folder"
	)
	options := []string{deny, once, always}
	if filepath.Dir(cwd) != cwd {
		options = append(options, parent)
	}
	call, err := ui.Submit(ctx, tui.UIRequest{Method: tui.UISelect, Title: "Trust project folder? " + cwd, Options: options})
	if err != nil {
		return trustDenied, err
	}
	result := call.Wait()
	if result.Cancelled || result.Value == nil {
		if err := ctx.Err(); err != nil {
			return trustDenied, err
		}
		return trustDenied, context.Canceled
	}
	switch *result.Value {
	case once:
		return trustAllowed, nil
	case always:
		return saveProjectTrust(cwd, home, "yes")
	case parent:
		return saveProjectTrust(cwd, home, "parent")
	default:
		return trustDenied, nil
	}
}

// toolHost prepares the execution configuration at startup and project switches.
type toolHost struct {
	mu                 sync.Mutex
	cwd, home          string
	options            options
	stderr             io.Writer
	target             *workspace.Workspace
	commands           *commandSet
	ui                 *tui.UI
	runtime            *modeRuntime
	runtimeInitialized bool
}

func (h *toolHost) close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime == nil {
		return nil
	}
	return h.runtime.close()
}

func (h *toolHost) installExecution(ctx context.Context, res *resources.Resources, routes *modelRoutes, trust projectTrust, model string, switchSession workspace.SwitchExecution) error {
	if h.options.verbose {
		fmt.Fprintf(h.stderr, "%d context files, %d skills\n", len(res.Context), len(res.Skills))
	}
	mode := agent.ToolExecutionMode(h.options.toolExecution)
	if mode == "" {
		if raw := res.Settings["toolExecution"]; raw != nil {
			if err := json.Unmarshal(raw, &mode); err != nil {
				return fmt.Errorf("toolExecution: %w", err)
			}
		}
	}
	if err := mode.Validate(); err != nil {
		return err
	}
	keys, err := loadKeybindings(res)
	if err != nil {
		return err
	}
	if switchSession != nil && h.runtime != nil {
		// Switching project directory invalidates any previous project's private sandbox copy.
		h.runtime.sandboxWS = nil
		h.runtime.sandboxState = ""
	}
	if err := h.initRuntimeFromSettings(ctx, res, routes); err != nil {
		return err
	}
	tools, err := h.buildModeTools(res, routes)
	if err != nil {
		return err
	}
	settings, err := h.options.configuredPreferences(res)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c := h.commands
	c.modelControlMu.Lock()
	defer c.modelControlMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	registry := routes.registry.Load()
	execution := routes.execution()
	system := res.SystemPromptWithReader(defaultCodingPrompt(tools), skillReader(tools))
	if switchSession != nil {
		_, err = switchSession(model, execution, system, tools)
	} else {
		_, err = h.target.SetExecution(execution, system, tools)
	}
	if err != nil {
		return err
	}
	_ = h.target.Controls().SetToolExecution(mode)
	applyGenerationPreferences(h.target.Controls(), &c.preferences, settings)
	c.preferences = settings
	c.routes.registry.Store(registry)
	if switchSession != nil {
		h.cwd = res.CWD
		if h.options.sessionDir == "" {
			c.dir = sessionDirectory(h.home, res.CWD)
		}
	}
	c.keys, c.res = keys, res
	c.projectTrusted = trust == trustAllowed || trust == trustEmpty
	h.options.sessionTrust = trust
	return nil
}
