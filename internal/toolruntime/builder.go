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
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/policy"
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
	ProtectedPaths    []string
	OptionalDenyRead  []string
	ProtectJournalDir bool

	TreeManager        *orchestrate.TreeManager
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

// Host-provided interactive tools. Only ACP sessions expose them, so they stay
// out of codingtools.ToolNames, but their names are reserved to stop an external
// MCP server from shadowing them.
const (
	AskUserToolName    = "ask_user"
	UpdatePlanToolName = "update_plan"
)

// ReservedBuiltinToolNames lists built-in coding, subagent, and deferred MCP
// proxy tool names that external MCP servers may not shadow.
func ReservedBuiltinToolNames() []string {
	names, _ := codingtools.ToolNames(codingtools.ModeExecute)
	names = append(names, orchestrate.ReservedSubagentToolNames()...)
	names = append(names, mcpclient.DeferredToolNames()...)
	return append(names, AskUserToolName, UpdatePlanToolName)
}

// TreeRuntimePolicy maps an EffectivePolicy and its computed allowed built-in
// tool slice to orchestrate.TreeRuntimePolicy, preserving the distinction
// between nil (unrestricted) and non-nil empty []string{} (empty whitelist).
func TreeRuntimePolicy(eff policy.EffectivePolicy, allowedBuiltins []string) orchestrate.TreeRuntimePolicy {
	schemaVer := 1
	if eff.AgentsEnabled {
		schemaVer = 3
	}
	var allowed []string
	if allowedBuiltins != nil {
		allowed = slices.Clone(allowedBuiltins)
	}
	return orchestrate.TreeRuntimePolicy{
		ParentMode:          eff.StoredModeString(),
		ParentSandboxMode:   string(eff.SandboxMode),
		ParentNetworkAccess: eff.NetworkAccess,
		ParentReadableRoots: slices.Clone(eff.ReadableRoots),
		ParentAllowedTools:  allowed,
		ParentNoBuiltins:    eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
		EnableV3Roles:       eff.AgentsEnabled,
		SchemaVersion:       schemaVer,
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
	treeMgr.UpdateConfig(prov, model, eff.StoredModeString(), cwd, childMCP)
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

	switch eff.SandboxMode {
	case policy.SandboxReadOnly:
		allRO, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allRO, allRO, eff.ToolFilter)
		if err != nil {
			return nil, err
		}
		roPolicy := codingtools.ReadOnlySandboxPolicy(cwd, eff.ReadableRoots)
		roPolicy.ProtectedPaths = append(roPolicy.ProtectedPaths, req.ProtectedPaths...)
		roPolicy.OptionalDenyRead = append(roPolicy.OptionalDenyRead, req.OptionalDenyRead...)
		var runner codingtools.CommandRunner
		if slices.Contains(names, "bash") {
			norm, err := codingtools.NormalizeSandboxPolicy(roPolicy)
			if err != nil {
				return nil, err
			}
			runner, err = newSandboxRunner(req, eff, norm)
			if err != nil {
				if runner != nil {
					if closeErr := runner.Close(); closeErr != nil {
						return nil, errors.Join(err, closeErr)
					}
					runner = nil
				}
				if !errors.Is(err, codingtools.ErrSandboxUnsupported) {
					return nil, err
				}
				cand.ReadOnlySandboxUnavailable = true
				names = slices.DeleteFunc(names, func(name string) bool { return name == "bash" })
			} else if runner == nil {
				return nil, fmt.Errorf("%w: read-only sandbox factory returned no runner", codingtools.ErrSandboxUnavailable)
			}
		}
		cand.AllowedBuiltins = names
		rb, err := codingtools.NewRestrictedHostBackendWithSandbox(cwd, true, runner, roPolicy)
		if err != nil {
			if runner != nil {
				err = errors.Join(err, runner.Close())
			}
			return nil, err
		}
		cand.SandboxBackend = rb
		rawPolicy, err := json.Marshal(rb.SandboxPolicy())
		if err != nil {
			return nil, err
		}
		cand.SandboxPolicyJSON = string(rawPolicy)
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(rb, names)
			if err != nil {
				return nil, err
			}
			tools = append(tools, base...)
		}

	case policy.SandboxDangerFullAccess:
		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			return nil, err
		}
		cand.AllowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.New(cwd, names)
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
					base = filejournal.Wrap(base, j)
				}
			}
			tools = append(tools, base...)
		}

	case policy.SandboxWorkspaceWrite:
		if req.OpenJournal != nil {
			j, tempDir, owned, err := req.OpenJournal(cwd)
			cand.Journal, cand.JournalTempDir, cand.JournalOwned = j, tempDir, owned
			if err != nil {
				return nil, err
			}
		}

		sbPolicy := buildWorkspaceWriteSandboxPolicy(cwd, eff, req.ProtectedPaths, req.OptionalDenyRead, cand.Journal, req.ProtectJournalDir)
		norm, err := codingtools.NormalizeSandboxPolicy(sbPolicy)
		if err != nil {
			return nil, err
		}
		runner, err := newSandboxRunner(req, eff, norm)
		if err != nil {
			if runner != nil {
				err = errors.Join(err, runner.Close())
			}
			return nil, err
		}
		sb, err := codingtools.NewRestrictedHostBackendWithSandbox(cwd, false, runner, sbPolicy)
		if err != nil {
			if runner != nil {
				err = errors.Join(err, runner.Close())
			}

			return nil, err
		}
		cand.SandboxBackend = sb
		rawPolicy, err := json.Marshal(sb.SandboxPolicy())
		if err != nil {
			return nil, err
		}
		cand.SandboxPolicyJSON = string(rawPolicy)

		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			return nil, err
		}
		cand.AllowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(sb, names)
			if err != nil {
				return nil, err
			}
			if cand.Journal != nil {
				cand.Journal.SetTargetValidator(sb.ResolveAuthorizedWriteTarget)
				base = filejournal.Wrap(base, cand.Journal)
			}
			tools = append(tools, base...)
		}

	default:
		return nil, fmt.Errorf("toolruntime: unsupported sandbox mode %q", eff.SandboxMode)
	}

	if req.TreeManager != nil && eff.SandboxMode != policy.SandboxReadOnly {
		tools = orchestrate.WrapParentTools(tools, req.TreeManager, cwd)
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
	if req.TreeManager != nil {
		switch {
		case eff.AgentsEnabled:
			runtimePolicy := TreeRuntimePolicy(eff, cand.AllowedBuiltins)
			tools = append(tools, req.TreeManager.ToolsForSchema(runtimePolicy.SchemaVersion)...)
		case req.EnableSubagents:
			tools = append(tools, req.TreeManager.Tools()...)
		}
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

func buildWorkspaceWriteSandboxPolicy(
	cwd string,
	eff policy.EffectivePolicy,
	protectedPaths []string,
	optionalDenyRead []string,
	journal *filejournal.Journal,
	protectJournalDir bool,
) codingtools.SandboxPolicy {
	sbPolicy := codingtools.WorkspaceWriteSandboxPolicy(cwd, eff.NetworkAccess, eff.ReadableRoots)
	sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, protectedPaths...)
	sbPolicy.OptionalDenyRead = append(sbPolicy.OptionalDenyRead, optionalDenyRead...)
	if protectJournalDir && journal != nil {
		if jDir := strings.TrimSpace(journal.StateDir()); jDir != "" && !slices.Contains(sbPolicy.ProtectedPaths, jDir) {
			sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, jDir)
		}
	}
	return sbPolicy
}
