package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/preferences"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
)

// commandSet binds project resources and local product commands to one session.
type commandSet struct {
	modelControlMu     sync.Mutex
	memorySessionName  string
	preferences        preferences.Values
	tuiModeExplicit    bool
	keys               map[string]string
	routes             *modelRoutes
	session            *workspace.Workspace
	dir                string
	sessionDir         string
	launchCWD          string
	openProjectSession func(context.Context, string, string) error
	host               *toolHost
	mu                 sync.RWMutex
	res                *resources.Resources
	saveTrust          func(string) (string, error)
	projectTrusted     bool
	interactive        bool
}

func (c *commandSet) StatusBadge() string {
	if c.host == nil {
		return ""
	}
	return c.host.statusBadge()
}

func (c *commandSet) builtinCommandNames() []string {
	return []string{"session", "export", "trust", "new", "clone", "effort", "name", "mode", "trace", "agents", "rewind", "diff"}
}

// CanRunWithoutArgs reports which commands offer a default action from the menu.
// Skill invocations are inserted for further editing.
func (c *commandSet) CanRunWithoutArgs(name string) bool {
	return slices.Contains(c.builtinCommandNames(), name)
}

func (c *commandSet) Names() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := c.builtinCommandNames()
	for _, s := range c.res.Skills {
		names = append(names, "skill:"+s.Name)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (c *commandSet) Run(ctx context.Context, name, args string) (string, error) {
	c.mu.RLock()
	res, dir := c.res, c.dir
	c.mu.RUnlock()
	switch name {
	case "name":
		return c.sessionName(args)
	case "effort":
		if args == "" {
			if level := c.CurrentModel().Thinking; level != provider.ThinkingDefault {
				return string(level), nil
			}
			return "provider default", nil
		}
		if err := c.SetEffort(args); err != nil {
			return "", err
		}
		return c.session.Model(), nil
	case "mode":
		if c.host == nil {
			return "", errors.New("execution mode control is unavailable")
		}
		return c.host.modeCommand(ctx, args)
	case "trace":
		if c.host == nil {
			return "", errors.New("trace is unavailable")
		}
		return c.host.traceCommand(args)
	case "agents":
		if c.host == nil {
			return "", errors.New("agents inspection is unavailable")
		}
		return c.host.agentsCommand(ctx, args)
	case "rewind":
		return c.rewindCommand(ctx, args)
	case "diff":
		return transcriptDiff(c.session.Entries(), c.session.Head(), args)
	case "new", "clone":
		var requestedMode string
		var hasRequestedMode bool
		if name == "new" && strings.TrimSpace(args) != "" {
			fields := strings.Fields(args)
			if isSandboxModeArg(fields[0]) {
				requestedMode = fields[0]
				hasRequestedMode = true
				args = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(args), fields[0]))
			} else if isRetiredLegacyModeArg(fields[0]) {
				return "", fmt.Errorf("legacy exec mode %q has been retired; use read-only, workspace-write, or danger-full-access", fields[0])
			}
		}
		if name == "new" && args == "" && c.session.Path() == "" {
			if err := c.newSession(ctx, "", ""); err != nil {
				return "", err
			}
			if hasRequestedMode && c.host != nil {
				return c.host.switchPolicyMode(ctx, requestedMode)
			}
			return "", nil
		}
		dst := args
		if dst == "" {
			dst = filepath.Join(dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+c.suffix())
		} else {
			dst = projectPath(res.CWD, dst)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			return "", err
		}
		if _, err := os.Stat(dst); err == nil {
			return "", fmt.Errorf("session already exists: %s", dst)
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if name == "new" {
			if err := c.newSession(ctx, dst, ""); err != nil {
				return "", err
			}
			if hasRequestedMode && c.host != nil {
				notice, err := c.host.switchPolicyMode(ctx, requestedMode)
				if err != nil {
					return dst, err
				}
				return dst + " (" + notice + ")", nil
			}
			return dst, nil
		}
		if err := c.session.ForkSession(ctx, dst, "", "at"); err != nil {
			return "", err
		}
		c.syncTreeModel()
		return dst, nil
	case "session":
		return c.sessionInfo()
	case "export":
		dst := args
		if dst == "" {
			dst = strings.TrimSuffix(c.session.Path(), filepath.Ext(c.session.Path())) + ".html"
		}
		dst = projectPath(res.CWD, dst)
		err := writeTranscript(dst, c.session)
		return dst, err
	case "trust":
		if args != "" {
			return c.saveTrust(args)
		}
		cwd, saved, trusted, err := c.ProjectTrust()
		if err != nil {
			return "", err
		}
		decision := "none"
		if saved != nil {
			label := "untrusted"
			if saved.Trusted {
				label = "trusted"
			}
			decision = fmt.Sprintf("%s (%s)", label, saved.Path)
		}
		return fmt.Sprintf("%s trusted=%t (saved: %s; use /trust yes, /trust parent, or /trust no)", cwd, trusted, decision), nil

	}
	if skill, ok := c.ExpandSkillInput("/" + name + " " + args); ok {
		return "", c.prompt(ctx, skill)
	}
	return "", fmt.Errorf("unknown command /%s", name)
}

func (c *commandSet) prompt(ctx context.Context, text string) error {
	return c.session.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}

func (c *commandSet) suffix() string {
	return ".sqlite"
}

func (c *commandSet) sessionName(name string) (string, error) {
	path := c.session.Path()
	if path == "" {
		return "", errors.New("a saved session is required to persist its name")
	}
	path += ".name"
	if name == "" {
		b, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return string(b), err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".dura-name-*")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.WriteString(name)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return "", err
	}
	return name, os.Rename(tmp.Name(), path)
}

func (c *commandSet) rewindCommand(ctx context.Context, args string) (string, error) {
	if c.session == nil {
		return "", errors.New("rewind requires an active session")
	}
	plan, err := transcript.PlanRewind(c.session.Entries(), c.session.Head(), args)
	if err != nil {
		return "", err
	}
	if plan.ListOnly {
		return transcript.FormatRewindList(plan.Turns, plan.PrevHead), nil
	}
	if err := c.session.Fork(ctx, plan.TargetEntryID); err != nil {
		return "", err
	}
	c.syncTreeModel()
	return transcript.FormatRewindResult(plan, c.session.Head()), nil
}

// NavigateTree selects a transcript branch without holding the host/model-control
// locks across the durable session mutation, then syncs the restored model into
// the subagent TreeManager.
func (c *commandSet) NavigateTree(ctx context.Context, id string, options transcript.TreeOptions) (string, error) {
	draft, err := c.session.NavigateTree(ctx, id, options)
	if err != nil {
		return "", err
	}
	c.syncTreeModel()
	return draft, nil
}

func (c *commandSet) ForkAt(ctx context.Context, id string) (string, error) {
	c.mu.RLock()
	dir := c.dir
	c.mu.RUnlock()
	for _, entry := range c.session.Entries() {
		if entry.ID != id || entry.Message == nil || entry.Message.Role != "user" {
			continue
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", err
		}
		dst := filepath.Join(dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+c.suffix())
		if err := c.session.ForkSession(ctx, dst, entry.ID, "before"); err != nil {
			return "", err
		}
		c.syncTreeModel()
		return dst, nil
	}
	return "", fmt.Errorf("unknown user message %q", id)
}
