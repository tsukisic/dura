// Package toolruntime provides the shared policy-to-tools builder, candidate
// execution runtime lifecycle (prepare / cleanup / ownership handoff), and
// TreeManager runtime-policy synchronization used by both CLI and durad.
package toolruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/opensandboxtool"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
)

// JournalOpener opens or constructs a candidate FileJournal for writable modes.
// If owned is true and tempDir is non-empty, Candidate.Cleanup removes tempDir
// when the candidate is discarded before commit.
type JournalOpener func(cwd string) (journal *filejournal.Journal, tempDir string, owned bool, err error)

// SandboxRunnerFunc optionally overrides sandbox CommandRunner creation.
type SandboxRunnerFunc func(eff policy.EffectivePolicy, norm codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)

// BuildRequest configures candidate toolset and sandbox runtime construction
// for an EffectivePolicy.
type BuildRequest struct {
	CWD               string
	Policy            policy.EffectivePolicy
	ApprovalMode      policy.ApprovalMode
	OpenSandbox       *policy.OpenSandboxConnection
	ProtectedPaths    []string
	OptionalDenyRead  []string
	ProtectJournalDir bool

	TreeManager        *orchestrate.TreeManager
	Processes          *procmanager.Manager
	RootSessionID      func() string
	ProcessRootAlias   string
	EnableSubagents    bool
	MCPTools           []agent.Tool
	DeferredMCPOptions mcpclient.DeferredOptions
	ExtraTools         []agent.Tool

	OpenJournal   JournalOpener
	SandboxRunner SandboxRunnerFunc
}

// Candidate holds pre-built tools and backend/journal resources prepared
// outside session commit locks. Call TakeResources upon successful commit to
// transfer ownership; Cleanup releases uncommitted resources safely.
type Candidate struct {
	CWD                        string
	Policy                     policy.EffectivePolicy
	AllowedBuiltins            []string
	Tools                      []agent.Tool
	SandboxBackend             *codingtools.RestrictedHostBackend
	SandboxPolicyJSON          string
	ReadOnlySandboxUnavailable bool
	Journal                    *filejournal.Journal
	JournalTempDir             string
	JournalOwned               bool

	cleanupOnce sync.Once
	cleanupErr  error
}

// TakeResources transfers ownership of candidate resources to the caller on
// commit. Subsequent Cleanup calls become no-ops.
func (c *Candidate) TakeResources() (backend *codingtools.RestrictedHostBackend, journal *filejournal.Journal, journalTempDir string, journalOwned bool) {
	if c == nil {
		return nil, nil, "", false
	}
	backend = c.SandboxBackend
	journal = c.Journal
	journalTempDir = c.JournalTempDir
	journalOwned = c.JournalOwned
	c.SandboxBackend = nil
	c.Journal = nil
	c.JournalTempDir = ""
	c.JournalOwned = false
	return backend, journal, journalTempDir, journalOwned
}

// Cleanup releases uncommitted resources and logs any close failure.
func (c *Candidate) Cleanup() {
	if err := c.Close(); err != nil {
		slog.Warn("toolruntime: close candidate", "error", err)
	}
}

// Close releases uncommitted resources and returns all cleanup errors.
func (c *Candidate) Close() error {
	if c == nil {
		return nil
	}
	c.cleanupOnce.Do(func() {
		backend, _, tempDir, owned := c.TakeResources()
		if backend != nil {
			c.cleanupErr = backend.Close()
		}
		if owned && tempDir != "" {
			c.cleanupErr = errors.Join(c.cleanupErr, os.RemoveAll(tempDir))
		}
	})
	return c.cleanupErr
}

// Built-in interactive and planning tool names. They stay out of
// codingtools.ToolNames (and subagent AllowedBuiltins), while their names are
// reserved to stop an external MCP server from shadowing them. ask_user is
// ACP-only; update_plan is offered across all sessions by Build.
const (
	AskUserToolName    = "ask_user"
	UpdatePlanToolName = codingtools.UpdatePlanToolName
)

// ReservedBuiltinToolNames lists built-in coding, subagent, and deferred MCP
// proxy tool names that external MCP servers may not shadow.
func ReservedBuiltinToolNames() []string {
	names, _ := codingtools.ToolNames(codingtools.ModeExecute)
	names = append(names, orchestrate.ReservedSubagentToolNames()...)
	names = append(names, mcpclient.DeferredToolNames()...)
	return append(names, AskUserToolName, UpdatePlanToolName, "bash_io", policy.OpenSandboxToolName)
}

// TreeRuntimePolicy maps an EffectivePolicy and its computed allowed built-in
// tool slice to orchestrate.TreeRuntimePolicy, preserving the distinction
// between nil (unrestricted) and non-nil empty []string{} (empty whitelist).
func TreeRuntimePolicy(eff policy.EffectivePolicy, allowedBuiltins []string) orchestrate.TreeRuntimePolicy {
	var allowed []string
	if allowedBuiltins != nil {
		allowed = slices.Clone(allowedBuiltins)
	}
	return orchestrate.TreeRuntimePolicy{
		ParentSandboxMode:   string(eff.SandboxMode),
		ParentNetworkAccess: eff.NetworkAccess,
		ParentReadableRoots: slices.Clone(eff.ReadableRoots),
		ParentAllowedTools:  allowed,
		ParentNoBuiltins:    eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
	}
}

// SyncTreeManager updates treeMgr's runtime config (including read-only MCP
// filtering when in read-only mode) and monotonic TreeRuntimePolicy ceiling.
func SyncTreeManager(
	treeMgr *orchestrate.TreeManager,
	prov agent.Provider,
	model, cwd string,
	eff policy.EffectivePolicy,
	allowedBuiltins []string,
	mcpTools []agent.Tool,
) {
	if treeMgr == nil {
		return
	}
	childMCP := mcpTools
	if eff.SandboxMode == policy.SandboxReadOnly && mcpTools != nil {
		filtered := mcpclient.FilterReadOnlyTools(mcpTools)
		if filtered == nil {
			filtered = []agent.Tool{}
		}
		childMCP = filtered
	}
	treeMgr.UpdateConfig(prov, model, cwd, childMCP)
	treeMgr.UpdateRuntimePolicy(TreeRuntimePolicy(eff, allowedBuiltins))
}

// ResolveCWD resolves the absolute working directory used for policy and tools.
func ResolveCWD(cwd string) (string, error) {
	if strings.TrimSpace(cwd) == "" {
		return os.Getwd()
	}
	return filepath.Abs(cwd)
}

// Build prepares a candidate tool catalog and backend/journal resources for
// req.Policy without mutating any live session state.
func Build(ctx context.Context, req BuildRequest) (_ *Candidate, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cwd, err := ResolveCWD(req.CWD)
	if err != nil {
		return nil, err
	}

	eff := req.Policy
	cand := &Candidate{CWD: cwd, Policy: eff}
	defer func() {
		if err != nil {
			err = errors.Join(err, cand.Close())
		}
	}()
	if eff.ToolFilter.NoTools {
		return cand, nil
	}

	var tools []agent.Tool
	includeOpenSandbox := false
	openSandboxEligible := isOpenSandboxEligible(eff, req.OpenSandbox, req.ApprovalMode)
	includeUpdatePlan, builtinFilter, err := filterUpdatePlanTool(eff.ToolFilter)
	if err != nil {
		return nil, err
	}

	switch eff.SandboxMode {
	case policy.SandboxReadOnly, policy.SandboxWorkspaceWrite:
		mode := codingtools.ModeExecute
		sandbox := codingtools.WorkspaceWriteSandboxPolicy(cwd, eff.NetworkAccess, eff.ReadableRoots)
		if eff.SandboxMode == policy.SandboxReadOnly {
			mode = codingtools.ModeReadOnly
			sandbox = codingtools.ReadOnlySandboxPolicy(cwd, eff.ReadableRoots)
		} else if req.OpenJournal != nil {
			j, tempDir, owned, err := req.OpenJournal(cwd)
			cand.Journal, cand.JournalTempDir, cand.JournalOwned = j, tempDir, owned
			if err != nil {
				return nil, err
			}
		}
		all, err := codingtools.ToolNames(mode)
		if err != nil {
			return nil, err
		}
		if openSandboxEligible {
			all = append(all, policy.OpenSandboxToolName)
		}
		names, err := policy.FilterBuiltinToolNames(all, all, builtinFilter)
		if err != nil {
			return nil, err
		}
		codingNames, wantOpenSandbox := splitOpenSandboxToolName(names)
		includeOpenSandbox = wantOpenSandbox
		sandbox.ProtectedPaths = append(sandbox.ProtectedPaths, req.ProtectedPaths...)
		sandbox.OptionalDenyRead = append(sandbox.OptionalDenyRead, req.OptionalDenyRead...)
		if req.ProtectJournalDir && cand.Journal != nil {
			sandbox.ProtectedPaths = append(sandbox.ProtectedPaths, cand.Journal.StateDir())
		}
		built, err := sandboxfactory.Build(ctx, sandboxfactory.Config{
			Policy: sandbox, Names: codingNames, Journal: cand.Journal,
			Runner: func(norm codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
				return newSandboxRunner(req, eff, norm)
			},
		})
		if err != nil {
			return nil, err
		}
		cand.SandboxBackend = built.Backend
		cand.AllowedBuiltins = built.Names
		cand.ReadOnlySandboxUnavailable = built.ReadOnlySandboxUnavailable
		rawPolicy, err := json.Marshal(built.Backend.SandboxPolicy())
		if err != nil {
			return nil, err
		}
		cand.SandboxPolicyJSON = string(rawPolicy)
		tools = built.Tools

	case policy.SandboxDangerFullAccess:
		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, err
		}
		if openSandboxEligible {
			allExec = append(allExec, policy.OpenSandboxToolName)
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, builtinFilter)
		if err != nil {
			return nil, err
		}
		codingNames, wantOpenSandbox := splitOpenSandboxToolName(names)
		includeOpenSandbox = wantOpenSandbox
		cand.AllowedBuiltins = codingNames
		if len(codingNames) > 0 {
			base, err := codingtools.New(cwd, codingNames)
			if err != nil {
				return nil, err
			}
			if req.OpenJournal != nil {
				j, tempDir, owned, err := req.OpenJournal(cwd)
				cand.Journal, cand.JournalTempDir, cand.JournalOwned = j, tempDir, owned
				if err != nil {
					return nil, err
				}
				if j != nil {
					base = filejournal.Wrap(base, j.Scoped(cwd, nil))
				}
			}
			tools = append(tools, base...)
		}

	default:
		return nil, fmt.Errorf("toolruntime: unsupported sandbox mode %q", eff.SandboxMode)
	}

	if req.TreeManager != nil && eff.SandboxMode != policy.SandboxReadOnly {
		tools = orchestrate.WrapParentTools(tools, req.TreeManager, cwd)
	}
	if req.Processes != nil {
		scope := codingtools.ProcessScope{
			Manager: req.Processes, RootID: req.RootSessionID, RootAlias: req.ProcessRootAlias, Owner: durable.RootConversationID,
			WorkDir: cwd, Sandbox: string(eff.SandboxMode),
			Network: eff.SandboxMode == policy.SandboxDangerFullAccess || eff.NetworkAccess,
		}
		if eff.SandboxMode != policy.SandboxReadOnly {
			scope.AcquireWrite = func(ctx context.Context) (func() error, error) {
				return req.TreeManager.AcquireBackgroundWrite(ctx, cwd)
			}
		}
		tools = codingtools.WithBackground(tools, cand.SandboxBackend, scope)
	}
	if includeOpenSandbox {
		protected := slices.Clone(req.ProtectedPaths)
		if req.ProtectJournalDir && cand.Journal != nil {
			protected = append(protected, cand.Journal.StateDir())
		}
		osTool, err := opensandboxtool.New(opensandboxtool.Config{
			CWD:              cwd,
			Connection:       *req.OpenSandbox,
			ProtectedPaths:   protected,
			OptionalDenyRead: req.OptionalDenyRead,
		})
		if err != nil {
			return nil, err
		}
		tools = append(tools, osTool)
	}
	if includeUpdatePlan && !hasToolNamed(req.ExtraTools, UpdatePlanToolName) {
		tools = append(tools, codingtools.NewUpdatePlanTool())
	}
	effectiveMCP := mcpclient.ApplyDeferredProxy(
		req.MCPTools,
		eff.SandboxMode == policy.SandboxReadOnly,
		req.DeferredMCPOptions,
	)
	tools = append(tools, effectiveMCP...)
	if len(req.ExtraTools) > 0 {
		tools = append(tools, req.ExtraTools...)
	}
	if req.TreeManager != nil && (eff.AgentsEnabled || req.EnableSubagents) {
		tools = append(tools, req.TreeManager.Tools()...)
	}
	cand.Tools = tools
	return cand, nil
}

func newSandboxRunner(req BuildRequest, eff policy.EffectivePolicy, norm codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
	if req.SandboxRunner != nil {
		return req.SandboxRunner(eff, norm)
	}
	return codingtools.NewOSSandboxRunner(norm)
}

func isOpenSandboxEligible(eff policy.EffectivePolicy, conn *policy.OpenSandboxConnection, approval policy.ApprovalMode) bool {
	if eff.SandboxMode == policy.SandboxReadOnly {
		return false
	}
	if eff.OpenSandbox == nil || !eff.OpenSandbox.Enabled || conn == nil {
		return false
	}
	if approval != policy.ApprovalExternal && approval != policy.ApprovalAsk {
		return false
	}
	return eff.OpenSandbox.ConfigHash != "" && eff.OpenSandbox.ConfigHash == conn.ConfigHash()
}

func splitOpenSandboxToolName(names []string) (codingNames []string, hasOpenSandbox bool) {
	if len(names) == 0 {
		return nil, false
	}
	codingNames = make([]string, 0, len(names))
	for _, name := range names {
		if name == policy.OpenSandboxToolName {
			hasOpenSandbox = true
			continue
		}
		codingNames = append(codingNames, name)
	}
	return codingNames, hasOpenSandbox
}

// filterUpdatePlanTool evaluates whether update_plan is enabled by filter and
// returns a ToolFilter suitable for policy.FilterBuiltinToolNames (stripping
// exact update_plan entries that policy.FilterBuiltinToolNames does not list).
func filterUpdatePlanTool(filter policy.ToolFilter) (bool, policy.ToolFilter, error) {
	if filter.NoTools || filter.NoBuiltins {
		return false, filter, nil
	}
	remaining := filter
	if filter.Tools == nil && !filter.ToolsExplicit {
		return !matchesAnyPattern(filter.ExcludeTools, UpdatePlanToolName), remaining, nil
	}
	if len(filter.Tools) == 0 {
		return false, remaining, nil
	}
	changes := strings.HasPrefix(filter.Tools[0], "+") || strings.HasPrefix(filter.Tools[0], "-")
	selected := changes
	kept := make([]string, 0, len(filter.Tools))
	for _, raw := range filter.Tools {
		change := strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-")
		if change != changes {
			return false, remaining, errors.New("use either a tool allowlist or +/- changes")
		}
		enable := !strings.HasPrefix(raw, "-")
		pat := raw
		if change {
			pat = raw[1:]
		}
		ok, err := path.Match(pat, UpdatePlanToolName)
		if err != nil {
			return false, remaining, fmt.Errorf("invalid tool pattern %q: %w", pat, err)
		}
		if ok {
			selected = enable
		}
		if pat == UpdatePlanToolName {
			continue
		}
		kept = append(kept, raw)
	}
	if selected && matchesAnyPattern(filter.ExcludeTools, UpdatePlanToolName) {
		selected = false
	}
	if changes {
		if len(kept) == 0 {
			remaining.Tools = nil
			remaining.ToolsExplicit = false
		} else {
			remaining.Tools = kept
		}
	} else {
		remaining.Tools = kept
		remaining.ToolsExplicit = true
	}
	return selected, remaining, nil
}

func matchesAnyPattern(patterns []string, name string) bool {
	for _, pattern := range patterns {
		if ok, _ := path.Match(pattern, name); ok {
			return true
		}
	}
	return false
}

func hasToolNamed(tools []agent.Tool, name string) bool {
	for _, tl := range tools {
		if tl != nil && tl.Spec().Name == name {
			return true
		}
	}
	return false
}
