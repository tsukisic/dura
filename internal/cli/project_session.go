package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/tui"
	"github.com/tsukisic/dura/workspace"
)

func (h *toolHost) openProjectSession(ctx context.Context, path, cwd string) error {
	return h.commands.session.SwitchConfigured(ctx, path, cwd, func(ctx context.Context, apply workspace.SwitchExecution) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if cwd == h.cwd {
			c := h.commands
			if c != nil {
				c.modelControlMu.Lock()
				defer c.modelControlMu.Unlock()
			}
			_, err := apply("", nil, "", nil)
			if err != nil {
				return err
			}
			if c != nil {
				c.syncTreeModelLocked()
			}
			return nil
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
		registry := routes.registry.Load()
		if model == "" {
			model, err = savedModelOrError(ctx, path, true, options, registry)
			if err != nil {
				if !h.commands.interactive || !errors.Is(err, errNoEndpointModel) {
					return err
				}
				if h.stderr != nil {
					_, _ = fmt.Fprintf(h.stderr, "%v; select one with /model\n", err)
				}
			}
		}
		if err := h.installExecution(ctx, base, routes, trust, model, apply); err != nil {
			return err
		}
		if h.commands.interactive && !h.commands.session.HasPending() && h.commands.session.Model() != "" {
			if _, err := registry.Resolve(h.commands.session.Model()); err != nil {
				if h.stderr != nil {
					_, _ = fmt.Fprintf(h.stderr, "saved session model: %v; select one with /model\n", err)
				}
			}
		}
		return nil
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
	mu                   sync.Mutex
	cwd, home            string
	options              options
	stderr               io.Writer
	target               *workspace.Workspace
	commands             *commandSet
	ui                   *tui.UI
	treeMgr              *orchestrate.TreeManager
	runtime              *modeRuntime
	runtimeInitialized   bool
	sandboxRunnerFactory toolruntime.SandboxRunnerFunc
	approvalPrompter     toolruntime.ApprovalPrompter
}

func (h *toolHost) close() error {
	h.mu.Lock()
	rt := h.runtime
	target := h.target
	h.mu.Unlock()
	if rt == nil {
		return nil
	}
	var drained <-chan struct{}
	if target != nil {
		if ch, err := target.SetTools(nil); err == nil {
			drained = ch
		}
	}
	return rt.closeWithDrain(drained)
}

func (h *toolHost) installExecution(ctx context.Context, res *resources.Resources, routes *modelRoutes, trust projectTrust, model string, switchSession workspace.SwitchExecution) (retErr error) {
	if h.options.verbose {
		_, _ = fmt.Fprintf(h.stderr, "%d context files, %d skills\n", len(res.Context), len(res.Skills))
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
	var prevMCP *mcpclient.Manager
	if switchSession != nil && h.runtime != nil {
		h.runtime.resetJournal()
		prevMCP = h.runtime.mcpManager
		prevDiscovered := h.runtime.mcpDiscovered
		h.runtime.mcpManager, h.runtime.mcpTools, h.runtime.mcpDiscovered = nil, nil, false
		defer func() {
			if retErr == nil {
				return
			}
			if h.runtime.mcpManager != nil {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				retErr = errors.Join(retErr, h.runtime.mcpManager.Close(cleanup))
				cancel()
			}
			h.runtime.mcpManager, h.runtime.mcpDiscovered = prevMCP, prevDiscovered
			h.runtime.mcpTools = nil
			if prevMCP != nil {
				h.runtime.mcpTools = prevMCP.Tools()
			}
		}()
	}
	resolved, err := h.initRuntimeFromSettings(ctx, res, routes)
	if err != nil {
		return err
	}
	needHooks := switchSession != nil || !h.runtime.hooksConfigured
	var (
		candidateHooks *hooks.CommandAdapter
		hookDiags      []hooks.Diagnostic
	)
	if needHooks {
		candidateHooks, err = h.buildCandidateHookAdapter(resolved, res.CWD)
		hookDiags = resolved.HookDiagnostics
		if err != nil {
			return err
		}
	}
	cand, err := h.buildCandidatePolicyTools(ctx, res, *h.runtime.effPolicy, h.runtime.effPolicy.AgentsEnabled || h.runtime.subagents)
	if err != nil {
		return err
	}
	defer cand.Cleanup()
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
	system := h.modeSystemPrompt(res, cand)
	var drained <-chan struct{}
	if switchSession != nil {
		drained, err = switchSession(model, execution, system, cand.Tools)
	} else {
		drained, err = h.target.SetExecution(execution, system, cand.Tools)
	}
	if err != nil {
		return err
	}
	h.runtime.systemPrompt = system
	oldSandboxBackend := h.commitCandidateLocked(cand, res, routes)
	if needHooks {
		h.publishHooks(candidateHooks, hookDiags)
	}
	if prevMCP != nil || oldSandboxBackend != nil {
		go func(m *mcpclient.Manager, sb *codingtools.RestrictedHostBackend, done <-chan struct{}) {
			if done != nil {
				timer := time.NewTimer(5 * time.Second)
				select {
				case <-done:
					timer.Stop()
				case <-timer.C:
				}
			}
			if sb != nil {
				if err := sb.Close(); err != nil {
					slog.Warn("close previous sandbox backend", "error", err)
				}
			}
			if m != nil {
				closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				if err := m.Close(closeCtx); err != nil {
					slog.Warn("close previous MCP clients", "error", err)
				}
				cancel()
			}
		}(prevMCP, oldSandboxBackend, drained)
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
