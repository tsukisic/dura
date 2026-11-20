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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/workspace"
)

// commandSet binds project resources and local product commands to one session.
type commandSet struct {
	modelControlMu    sync.Mutex
	scopedModels      []provider.Model
	memorySessionName string
	theme             string
	preferences       preferences.Values
	themeExplicit     bool
	tuiModeExplicit   bool
	keys              map[string]string
	routes            *modelRoutes
	session           *workspace.Workspace
	dir               string
	mu                sync.RWMutex
	res               *resources.Resources
	reload            func(context.Context) error
	saveTrust         func(string) (string, error)
	projectTrusted    bool
	external          sdk.Commands
	mcpStatus         func() string
	ui                *sdk.UI
	interactive       bool
}

func (c *commandSet) builtinCommandNames() []string {
	names := []string{"session", "export", "trust", "reload", "mcp", "new", "clone", "import", "sessions", "open", "continue", "scoped-models", "fork-at", "thinking", "models", "theme", "share", "name", "auth", "login", "logout"}
	return names
}

// CanRunWithoutArgs reports which commands offer a default action from the menu.
// Templates, skills, and extension commands are inserted for further editing.
func (c *commandSet) CanRunWithoutArgs(name string) bool {
	switch name {
	case "fork-at", "import", "open":
		return false
	default:
		return slices.Contains(c.builtinCommandNames(), name)
	}
}

func (c *commandSet) Names() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := c.builtinCommandNames()
	for _, p := range c.res.Prompts {
		names = append(names, p.Name)
	}
	for _, s := range c.res.Skills {
		names = append(names, "skill:"+s.Name)
	}
	if c.external != nil {
		names = append(names, c.external.Names()...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (c *commandSet) Run(ctx context.Context, name, args string) (string, error) {
	c.mu.RLock()
	res, ext, status := c.res, c.external, c.mcpStatus
	c.mu.RUnlock()
	switch name {
	case "auth", "login", "logout":
		return runAuthUI(ctx, c.ui, res.Home, name, args, c.routes.registry.current())
	case "fork-at":
		for _, entry := range c.session.Entries() {
			if entry.ID != args || entry.Message == nil || entry.Message.Role != "user" {
				continue
			}
			if err := os.MkdirAll(c.dir, 0700); err != nil {
				return "", err
			}
			dst := filepath.Join(c.dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+c.suffix())
			return dst, c.session.ForkSession(ctx, dst, entry.ID, "before")
		}
		return "", fmt.Errorf("unknown user message %q", args)
	case "share":
		return shareTranscript(ctx, c.session)
	case "name":
		return c.sessionName(args)
	case "theme":
		if args == "" {
			return strings.Join(c.ThemeNames(), "\n"), nil
		}
		return args, c.SetTheme(args)
	case "scoped-models":
		if args != "" {
			if err := c.SetScopedModels(splitSelection(args)); err != nil {
				return "", err
			}
		}
		var selectors []string
		for _, m := range c.ScopedModels() {
			selectors = append(selectors, m.Selector())
		}
		return strings.Join(selectors, "\n"), nil
	case "models":
		c.mu.RLock()
		models := c.routes.registry.List()
		c.mu.RUnlock()
		var names []string
		for _, m := range models {
			names = append(names, m.Selector())
		}
		return strings.Join(names, "\n"), nil
	case "thinking":
		c.modelControlMu.Lock()
		defer c.modelControlMu.Unlock()
		id, level := splitLevel(c.session.Model())
		if args == "" {
			if level == "" {
				return "provider default", nil
			}
			return string(level), nil
		}
		if _, err := provider.ParseThinkingLevel(args); err != nil {
			return "", err
		}
		sel, err := c.routes.resolve(id + ":" + args)
		if err != nil {
			return "", err
		}
		return sel, c.setModel(sel)
	case "continue":
		return "", c.session.Resume(ctx)
	case "sessions":
		files, err := listSessions(c.dir)
		var names []string
		for _, f := range files {
			names = append(names, f.path)
		}
		return strings.Join(names, "\n"), err
	case "open":
		if args == "" {
			return "", errors.New("usage: /open PATH")
		}
		if _, err := os.Stat(args); err != nil {
			return "", err
		}
		return args, c.session.Switch(ctx, args)
	case "new", "clone", "import":
		if name == "new" && args == "" && c.session.Path() == "" {
			return "", c.newSession(ctx, "", "")
		}
		dst := args
		if dst == "" || name == "import" {
			dst = filepath.Join(c.dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+c.suffix())
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			return "", err
		}
		if _, err := os.Stat(dst); err == nil {
			return "", fmt.Errorf("session already exists: %s", dst)
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		switch name {
		case "new":
			return dst, c.newSession(ctx, dst, "")
		case "clone":
			return dst, c.session.ForkSession(ctx, dst, "", "at")
		case "import":
			if args == "" {
				return "", errors.New("usage: /import PATH")
			}
			if err := c.session.Import(ctx, args, dst); err != nil {
				return "", err
			}
		}
		return dst, c.session.Switch(ctx, dst)
	case "mcp":
		if args != "" {
			var text strings.Builder
			err := mcpSlash(ctx, args, res.CWD, res.Home, res.Trusted, &text, c.reload)
			return text.String(), err
		}
		if status == nil {
			return "No MCP servers", nil
		}
		return status(), nil
	case "session":
		return fmt.Sprintf("%s\n%d messages in active context", c.session.Path(), len(c.session.Messages())), nil
	case "export":
		dst := args
		if dst == "" {
			dst = strings.TrimSuffix(c.session.Path(), filepath.Ext(c.session.Path())) + ".html"
		}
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
	case "reload":
		if err := c.reload(ctx); err != nil {
			return "", err
		}
		return "Reloaded project resources and tools", nil
	}
	if prompt, ok := c.ExpandPromptInput("/" + name + " " + args); ok {
		return "", c.prompt(ctx, prompt)
	}
	if ext != nil && slices.Contains(ext.Names(), name) {
		return ext.Run(ctx, name, args)
	}
	return "", fmt.Errorf("unknown command /%s", name)
}

func (c *commandSet) prompt(ctx context.Context, text string) error {
	return c.session.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}

func (c *commandSet) suffix() string {
	if c.session.Engine() == "durable" {
		return ".sqlite"
	}
	return ".jsonl"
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
	tmp, err := os.CreateTemp(filepath.Dir(path), ".gopi-name-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(name)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return "", err
	}
	return name, os.Rename(tmp.Name(), path)
}
