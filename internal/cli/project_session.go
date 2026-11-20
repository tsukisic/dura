package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/workspace"
)

func (h *toolHost) openProjectSession(ctx context.Context, path, cwd string) error {
	return h.commands.session.SwitchConfigured(ctx, path, cwd, func(ctx context.Context, apply workspace.SwitchExecution) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed {
			return errors.New("tool host is closed")
		}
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
		routes, model, err := modelSetup(options, cwd, h.home)
		if err != nil {
			return err
		}
		generation, err := startExtensionGeneration(ctx, base, h.ui)
		if err != nil {
			return err
		}
		// The installer owns the extension once all project inputs are ready.
		installed := false
		defer func() {
			if generation != nil && !installed {
				if err := generation.host.Close(); err != nil {
					fmt.Fprintln(h.stderr, err)
				}
			}
		}()
		catalog, err := generation.discover(ctx, base.CWD, "startup", options.flagOverrides)
		if err != nil {
			return err
		}
		registry := routes.registry.base
		if catalog != nil {
			registry, err = withExtensionModels(registry, catalog.Resources())
			if err != nil {
				return err
			}
		}
		if routes.direct == nil {
			options.modelPreferences = usableModelPreferences(options.modelPreferences, routes, registry, h.stderr)
			model, err = options.initialRegistryModel(registry, model)
			if err != nil {
				return err
			}
		}
		model, err = routes.resolveIn(model, registry)
		if err != nil {
			return err
		}
		if routes.direct == nil && options.thinking != "" {
			model, err = registry.SelectModel(model, nil, &options.thinking)
			if err != nil {
				return err
			}
		}
		installed = true
		return h.installExecution(ctx, base, generation, catalog, routes.registry.base, registry, trust, model, apply)
	})
}

func askSessionTrust(ctx context.Context, ui *sdk.UI, cwd, home string) (projectTrust, error) {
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
	call, err := ui.Submit(ctx, sdk.UIRequest{Method: sdk.UISelect, Title: "Trust project folder? " + cwd, Options: options})
	if err != nil {
		return trustDenied, err
	}
	result := call.Wait()
	if result.Cancelled || result.Value == nil {
		if err := ctx.Err(); err != nil {
			return trustDenied, err
		}
		return trustDenied, agent.ErrHookCanceled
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
