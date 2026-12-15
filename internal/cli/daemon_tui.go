package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/preferences"
	"github.com/tsukisic/dura/tui"
)

func (o options) useDaemon(home, cwd string) bool {
	if o.standalone || o.offline || o.ephemeral || o.listModels || o.sessionDir != "" || o.sessionID != "" ||
		o.providerOverride || o.deepSeekThinking || o.noTools || o.noBuiltins || o.toolsExplicit || o.excludeTools != "" ||
		o.system != "" || len(o.appendSystem) != 0 || o.noContext || o.noSkills || len(o.skills) != 0 ||
		o.mcpURL != "" || o.mcpConfig != "" || o.hooksConfig != "" || o.traceFile != "" || o.toolExecution != "" ||
		o.compactTokensExplicit || o.keepMessages != 4 {
		return false
	}
	for _, selector := range []string{o.session, o.sourceFork} {
		if strings.ContainsAny(selector, "/\\") || strings.HasSuffix(selector, ".sqlite") {
			path := projectPath(cwd, selector)
			root := filepath.Join(home, "sessions")
			rel, err := filepath.Rel(root, path)
			if err != nil || !filepath.IsLocal(rel) {
				return false
			}
		}
	}
	return true
}

func runDaemonTUI(ctx context.Context, o options, home, cwd string, in, out *os.File, stderr io.Writer, runTUI tuiRunner) error {
	dataDir, err := resolveDaemonDataDir(o.dataDir)
	if err != nil {
		return err
	}
	build, err := daemon.CurrentBuild(ctx)
	if err != nil {
		return err
	}
	conn, warning, err := ensureDaemon(ctx, dataDir, build, launchDaemon)
	if err != nil {
		return err
	}
	ui := tui.NewUI()
	defer ui.Close()
	if warning != "" {
		_, _ = fmt.Fprintln(stderr, warning)
	}
	c, err := newDaemonConversation(ctx, conn, cwd, warning, ui, stderr)
	if err != nil {
		return err
	}
	defer c.Close()

	if err := c.startSession(ctx, o, home, cwd, in, stderr); err != nil {
		return err
	}
	if o.sessionName != "" {
		if _, err := c.Run(ctx, "name", o.sessionName); err != nil {
			return err
		}
	}
	base, err := o.loadResourceInventory(c.WorkingDirectory(), home, false)
	if err != nil {
		return err
	}
	settings, err := o.configuredPreferences(base)
	if err != nil {
		return err
	}
	var initial []agent.Message
	if len(o.args) > 0 {
		initial, err = readPrompts("", o.args)
		if err != nil {
			return err
		}
	}
	return runTUI(ctx, c, in, out, initial, tui.Options{UI: ui, Regular: settings.TUIMode == preferences.Regular}, c)
}

func (c *daemonConversation) startSession(ctx context.Context, o options, home, cwd string, in *os.File, stderr io.Writer) error {
	switch {
	case o.session != "":
		return c.OpenSession(ctx, o.session)
	case o.sourceFork != "":
		saved, err := c.resolveSaved(ctx, o.sourceFork)
		if err != nil {
			return err
		}
		_, err = c.selectSession(ctx, "session/fork", acp.ForkSessionParams{SessionID: saved.ID, CWD: cwd})
		return err
	case o.latest || o.resume:
		path, err := o.sessionPath(home, cwd, in, stderr)
		if err != nil {
			return err
		}
		return c.OpenSession(ctx, path)
	}
	trusted := o.sessionTrust == trustAllowed
	model := o.model
	if o.providerName != "" {
		if model != "" {
			model = qualifyModel(o.providerName, model)
		} else {
			model = o.providerName
		}
	}
	if o.thinking != "" && model != "" {
		model += ":" + o.thinking
	}
	local := &acp.LocalSessionOptions{Model: model, Sandbox: o.sandboxMode, Approval: o.approvalMode, ProjectTrusted: &trusted}
	if o.networkAccessExplicit {
		local.Network = &o.networkAccess
	}
	if o.subagentsExplicit {
		local.Subagents = &o.subagents
	}
	if _, err := c.newSession(ctx, acp.NewSessionParams{CWD: cwd, Local: local}); err != nil {
		return err
	}
	if o.thinking != "" && model == "" {
		return c.setConfig(ctx, "thought_level", o.thinking)
	}
	return nil
}

func savedSelector(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("session path is required")
	}
	return strings.TrimSuffix(filepath.Base(path), ".sqlite"), nil
}
