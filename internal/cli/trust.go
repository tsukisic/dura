package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/tsukisic/gopi/internal/tui"
	"github.com/tsukisic/gopi/resources"
)

type projectTrust uint8

const (
	trustUnresolved projectTrust = iota
	trustDenied
	trustAllowed
	// An empty project starts without a prompt. Keep gated loaders disabled
	// so resources added after this check still require a trust decision.
	trustEmpty
)

func trustState(trusted bool) projectTrust {
	if trusted {
		return trustAllowed
	}
	return trustDenied
}

func (o options) resolveProjectTrust(cwd, home string) (state projectTrust, ask bool, err error) {
	switch {
	case o.ignoreProject:
		return trustDenied, false, nil
	case o.approve:
		return trustAllowed, false, nil
	case o.sessionTrust != trustUnresolved:
		return o.sessionTrust, false, nil
	}
	saved, err := resources.FindTrust(cwd, home)
	if err != nil {
		return trustDenied, false, err
	}
	if saved != nil {
		return trustState(saved.Trusted), false, nil
	}
	hasResources, err := resources.HasProjectResources(cwd, home)
	if err != nil {
		return trustDenied, false, err
	}
	if !hasResources {
		return trustEmpty, false, nil
	}
	policy, err := readDefaultTrust(home)
	if err != nil {
		return trustDenied, false, err
	}
	switch policy {
	case "ask":
		return trustDenied, true, nil
	case "always":
		return trustAllowed, false, nil
	case "never":
		return trustDenied, false, nil
	default:
		return trustDenied, false, fmt.Errorf("defaultProjectTrust must be ask, always, or never (got %q)", policy)
	}
}

func (o options) startupTrust(ctx context.Context, cwd, home string, in, out *os.File) (projectTrust, error) {
	// --trust with a prompt also selects the startup state. The final parser
	// saves the decision after validating the full invocation.
	if !o.approve && !o.ignoreProject && o.trust != "" {
		return trustState(o.trust == "yes"), nil
	}
	state, ask, err := o.resolveProjectTrust(cwd, home)
	if err != nil || !ask || o.helpRequested || o.listModels ||
		o.frontendMode(in, out) != "tui" || !isTerminal(in) || !isTerminal(out) {
		return state, err
	}
	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return trustDenied, err
	}
	choice, err := tui.SelectStartupTrust(ctx, in, out, cwd)
	if err != nil {
		return trustDenied, err
	}
	switch choice {
	case "session-yes":
		return trustAllowed, nil
	case "yes", "parent", "no":
		return saveProjectTrust(cwd, home, choice)
	default:
		return trustDenied, nil
	}
}

func saveProjectTrust(cwd, home, choice string) (projectTrust, error) {
	switch choice {
	case "parent":
		return trustAllowed, resources.TrustParent(cwd, home)
	case "yes", "no":
		trusted := choice == "yes"
		return trustState(trusted), resources.SetTrust(cwd, home, trusted)
	default:
		return trustDenied, errors.New("usage: /trust [yes|parent|no]")
	}
}

func (c *commandSet) ProjectTrust() (cwd string, saved *resources.TrustDecision, trusted bool, err error) {
	c.mu.RLock()
	res, trusted := c.res, c.projectTrusted
	c.mu.RUnlock()
	saved, err = resources.FindTrust(res.CWD, res.Home)
	return res.CWD, saved, trusted, err
}

func (h *toolHost) saveTrust(choice string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := saveProjectTrust(h.cwd, h.home, choice)
	if err != nil {
		return "", err
	}
	if h.options.approve || h.options.ignoreProject {
		return "Saved project trust. The command-line trust override applies until restart.", nil
	}
	h.pendingTrust = true
	return "Saved project trust. Use /reload to apply it.", nil
}

func readDefaultTrust(home string) (string, error) {
	settings, err := resources.ReadUserSettings(home)
	if err != nil {
		return "", err
	}
	policy := "ask"
	if raw := settings["defaultProjectTrust"]; raw != nil {
		if err := json.Unmarshal(raw, &policy); err != nil {
			return "", fmt.Errorf("defaultProjectTrust: %w", err)
		}
	}
	return policy, nil
}

func (c *commandSet) DefaultTrustPolicy() (string, error) {
	c.mu.RLock()
	home := c.res.Home
	c.mu.RUnlock()
	return readDefaultTrust(home)
}

func (c *commandSet) SaveDefaultTrustPolicy(policy string) error {
	switch policy {
	case "ask", "always", "never":
		c.mu.RLock()
		home := c.res.Home
		c.mu.RUnlock()
		return resources.SetUserSetting(home, "defaultProjectTrust", policy)
	default:
		return fmt.Errorf("unknown project trust policy %q", policy)
	}
}
