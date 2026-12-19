package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/mcpclient"
)

// DefaultJournalDir returns the default file journal directory derived from a
// persisted session database path.
func DefaultJournalDir(dbPath string) string {
	return strings.TrimSuffix(dbPath, filepath.Ext(dbPath)) + ".journal"
}

func filterChildBuiltinNames(desired []string, cfg TreeConfig) []string {
	if cfg.ParentNoBuiltins {
		return nil
	}
	if cfg.ParentAllowedTools == nil {
		return desired
	}
	allowed := make(map[string]bool, len(cfg.ParentAllowedTools))
	for _, n := range cfg.ParentAllowedTools {
		allowed[n] = true
	}
	out := make([]string, 0, len(desired))
	for _, n := range desired {
		if allowed[n] {
			out = append(out, n)
		}
	}
	return out
}

// BuildChildToolCatalog checks recovery candidates against the same persisted
// ancestry and current root ceiling as the live child resolver.
func (m *TreeManager) BuildChildToolCatalog(ctx context.Context, records map[string]SubagentRecord, id string) ([]agent.Tool, func() error, error) {
	cfg := m.config()
	if _, _, err := childCeiling(SubagentTreeState{Agents: records}, cfg, id); err != nil {
		return nil, nil, err
	}
	return m.buildChildToolsWithCloser(ctx, nil, records[id], cfg)
}

func (m *TreeManager) buildChildToolsWithCloser(ctx context.Context, root *durablesession.Session, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, func() error, error) {
	if err := checkChildPolicy(rootChildCeiling(cfg), subagentPolicy{sandbox: rec.Sandbox, network: rec.Network}); err != nil {
		return nil, nil, err
	}
	readOnlyChild := rec.Sandbox == readOnly
	mode := codingtools.ModeExecute
	sandbox := codingtools.WorkspaceWriteSandboxPolicy(rec.WorkDir, rec.Network, cfg.ParentReadableRoots)
	switch rec.Sandbox {
	case readOnly:
		mode = codingtools.ModeReadOnly
		sandbox = codingtools.ReadOnlySandboxPolicy(rec.WorkDir, cfg.ParentReadableRoots)
	case dangerFullAccess:
		// Inherit host write access for bash while retaining kernel enforcement
		// of session storage protections and the requested network boundary.
		sandbox.WritableRoots = []string{string(filepath.Separator)}
	}
	names, err := codingtools.ToolNames(mode)
	if err != nil {
		return nil, nil, err
	}
	names = filterChildBuiltinNames(names, cfg)
	var journal *filejournal.Journal
	if slices.Contains(names, "edit") {
		journal, err = m.rootJournal(ctx, root, cfg)
		if err != nil {
			return nil, nil, err
		}
	}
	db, journalDir := cfg.SessionDB, cfg.JournalDir
	if db == "" && root != nil {
		db = root.Path()
	}
	if journalDir == "" {
		switch {
		case journal != nil:
			journalDir = journal.StateDir()
		case cfg.Journal != nil:
			journalDir = cfg.Journal.StateDir()
		case db != "":
			journalDir = DefaultJournalDir(db)
		default:
			journalDir = cfg.StateDir
		}
	}
	sandbox.ProtectedPaths, err = sandboxfactory.ProtectedPaths(ctx, db, journalDir)
	if err != nil {
		return nil, nil, err
	}
	sandbox.ProtectRuntimeFiles = true
	sandbox.OptionalDenyRead = append(sandbox.OptionalDenyRead, cfg.ExtraOptionalDenyRead...)
	built, err := sandboxfactory.Build(ctx, sandboxfactory.Config{
		Policy: sandbox, Names: names, Journal: journal, Runner: cfg.SandboxRunnerFactory,
	})
	if err != nil {
		return nil, nil, err
	}
	tools := codingtools.WithBackground(built.Tools, built.Backend, codingtools.ProcessScope{
		Manager: cfg.Processes, RootAlias: cfg.ProcessRootAlias, RootID: func() string {
			if root != nil {
				return root.SessionID()
			}
			return ""
		}, Owner: rec.ID,
		WorkDir: rec.WorkDir, Sandbox: rec.Sandbox, Network: rec.Network,
		AcquireWrite: childBackgroundWriteGuard(readOnlyChild),
		CheckStart:   m.checkChildProcessStart(root, rec.ID, cfg.ParentReadableRoots),
	})
	tools = append(tools, mcpclient.ApplyDeferredProxy(cfg.MCPTools, readOnlyChild, mcpclient.DeferredOptions{})...)
	tools = append(tools, cfg.ExtraChildTools...)
	if rec.Depth < cfg.MaxDepth {
		tools = append(tools, m.toolsForCaller(callerScope{
			agentID: rec.ID, depth: rec.Depth, rootSession: root,
		})...)
	}
	return tools, built.Backend.Close, nil
}

func (m *TreeManager) checkChildProcessStart(root *durablesession.Session, id string, readableRoots []string) func(context.Context) error {
	return func(ctx context.Context) error {
		if root == nil {
			return errors.New("orchestrate: no live root session")
		}
		cfg := m.config()
		if !slices.Equal(readableRoots, cfg.ParentReadableRoots) || len(filterChildBuiltinNames([]string{"bash"}, cfg)) == 0 {
			return errors.New("orchestrate: child bash scope changed during the turn")
		}
		return root.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readTreeStateTx(tx)
			if err != nil {
				return err
			}
			rec, ok := state.Agents[id]
			if !ok || rec.Cancelled {
				return fmt.Errorf("orchestrate: subagent %q is canceled", id)
			}
			_, _, err = childCeiling(state, cfg, id)
			return err
		})
	}
}

// Writable background processes are initially restricted to root sessions.
func childBackgroundWriteGuard(readOnly bool) func(context.Context) (func() error, error) {
	if readOnly {
		return nil
	}
	return func(context.Context) (func() error, error) {
		return nil, errors.New("writable background bash requires the root conversation")
	}
}

type childPreToolPolicyHooks struct {
	parent durablesession.HookMiddleware
	check  func(string) error
}

func (w childPreToolPolicyHooks) PreToolFailPolicy() durablesession.FailPolicy {
	return durablesession.FailClosed
}

func (w childPreToolPolicyHooks) SessionStart(context.Context, durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	return durablesession.SessionStartResult{}, nil
}

func (w childPreToolPolicyHooks) BeforePrompt(context.Context, durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	return durablesession.BeforePromptResult{}, nil
}

func (w childPreToolPolicyHooks) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	if err := w.check(ev.ToolName); err != nil {
		return durablesession.PreToolUseResult{}, err
	}
	if w.parent == nil {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
	}
	result, err := w.parent.PreToolUse(ctx, ev)
	if err == nil && (result.Decision == "" || result.Decision == durablesession.PreToolAllow) {
		// A user approval or shell hook may have waited while policy changed.
		if scopeErr := w.check(ev.ToolName); scopeErr != nil {
			return durablesession.PreToolUseResult{}, scopeErr
		}
	}
	return result, err
}

func (w childPreToolPolicyHooks) PostToolUse(context.Context, durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	return durablesession.PostToolUseResult{}, nil
}

func (w childPreToolPolicyHooks) TurnEnd(context.Context, durablesession.TurnEndEvent) error {
	return nil
}

func (w childPreToolPolicyHooks) SubagentStop(context.Context, durablesession.SubagentStopEvent) error {
	return nil
}

type childScopeBindableHooks interface {
	WithChildScope(string, string, func(string) agent.Tool) durablesession.HookMiddleware
}

func (m *TreeManager) childHooks(root *durablesession.Session, cfg TreeConfig, rec SubagentRecord, childTools []agent.Tool) durablesession.HookMiddleware {
	parent := cfg.Hooks
	if parent == nil && root != nil {
		parent = root.Hooks()
	}
	if bindable, ok := parent.(childScopeBindableHooks); ok {
		tools := slices.Clone(childTools)
		parent = bindable.WithChildScope(rec.ID, rec.Sandbox, func(name string) agent.Tool {
			for _, tl := range tools {
				if tl != nil && tl.Spec().Name == name {
					return tl
				}
			}
			return nil
		})
	}
	return childPreToolPolicyHooks{parent: parent, check: func(name string) error {
		current := m.config()
		if err := checkChildPolicy(rootChildCeiling(current), subagentPolicy{sandbox: rec.Sandbox, network: rec.Network}); err != nil {
			return err
		}
		switch name {
		case "read", "edit", "bash", "bash_io":
			if name == "bash_io" {
				name = "bash"
			}
			if len(filterChildBuiltinNames([]string{name}, current)) == 0 {
				return fmt.Errorf("orchestrate: child tool %q exceeds current parent tool ceiling", name)
			}
		}
		return nil
	}}
}
