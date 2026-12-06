// Package toolruntime provides the shared policy-to-tools builder, candidate
// execution runtime lifecycle (prepare / cleanup / ownership handoff), and
// TreeManager runtime-policy synchronization used by both CLI and durad.
package toolruntime

import (
	"context"
	"encoding/json"
	"fmt"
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
	CWD                 string
	Policy              policy.EffectivePolicy
	Source              string // "cli", "acp", "queue", ""
	SessionID           string
	ProtectedPaths      []string
	ProtectJournalDir   bool
	FallbackDockerImage string

	TreeManager     *orchestrate.TreeManager
	EnableSubagents bool
	MCPTools        []agent.Tool
	ExtraTools      []agent.Tool

	OpenJournal   JournalOpener
	SandboxRunner SandboxRunnerFunc
}

// Candidate holds pre-built tools and backend/journal resources prepared
// outside session commit locks. Call TakeResources upon successful commit to
// transfer ownership; Cleanup releases uncommitted resources safely.
type Candidate struct {
	Policy            policy.EffectivePolicy
	AllowedBuiltins   []string
	Tools             []agent.Tool
	SandboxBackend    *codingtools.RestrictedHostBackend
	SandboxPolicyJSON string
	SandboxImageRef   string
	Journal           *filejournal.Journal
	JournalTempDir    string
	JournalOwned      bool

	cleanupOnce sync.Once
	committed   bool
}

// TakeResources transfers ownership of candidate resources to the caller on
// commit. Subsequent Cleanup calls become no-ops.
func (c *Candidate) TakeResources() (backend *codingtools.RestrictedHostBackend, journal *filejournal.Journal, journalTempDir string, journalOwned bool) {
	if c == nil {
		return nil, nil, "", false
	}
	c.committed = true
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

// Cleanup releases candidate resources if ownership was not transferred via
// TakeResources. Safe to call multiple times.
func (c *Candidate) Cleanup() {
	if c == nil {
		return
	}
	c.cleanupOnce.Do(func() {
		if c.committed {
			return
		}
		if c.SandboxBackend != nil {
			_ = c.SandboxBackend.Close()
			c.SandboxBackend = nil
		}
		if c.JournalOwned && c.JournalTempDir != "" {
			_ = os.RemoveAll(c.JournalTempDir)
			c.JournalTempDir = ""
			c.JournalOwned = false
		}
	})
}

// ReservedBuiltinToolNames lists built-in coding and subagent tool names that
// MCP servers may not shadow.
func ReservedBuiltinToolNames() []string {
	names, _ := codingtools.ToolNames(codingtools.ModeExecute)
	names = append(names, "spawn_subagents")
	return append(names, orchestrate.ReservedSubagentToolNames()...)
}

// TreeRuntimePolicy maps an EffectivePolicy and its computed allowed built-in
// tool slice to orchestrate.TreeRuntimePolicy, preserving the distinction
// between nil (unrestricted) and non-nil empty []string{} (empty whitelist).
func TreeRuntimePolicy(eff policy.EffectivePolicy, allowedBuiltins []string) orchestrate.TreeRuntimePolicy {
	schemaVer := 1
	if !eff.IsLegacy() {
		schemaVer = 3
	}
	var allowed []string
	if allowedBuiltins != nil {
		allowed = slices.Clone(allowedBuiltins)
	}
	return orchestrate.TreeRuntimePolicy{
		ParentMode:           eff.StoredModeString(),
		ParentSandboxMode:    string(eff.SandboxMode),
		ParentSandboxBackend: string(eff.SandboxBackend),
		ParentNetworkAccess:  eff.NetworkAccess,
		ParentSandboxImage:   eff.SandboxImage,
		ParentReadableRoots:  slices.Clone(eff.ReadableRoots),
		ParentAllowedTools:   allowed,
		ParentNoBuiltins:     eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
		EnableV3Roles:        !eff.IsLegacy(),
		SchemaVersion:        schemaVer,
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

// Build prepares a candidate tool catalog and backend/journal resources for
// req.Policy without mutating any live session state.
func Build(ctx context.Context, req BuildRequest) (*Candidate, error) {
	cwd := strings.TrimSpace(req.CWD)
	if cwd == "" {
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			return nil, err
		}
	}
	cwd, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}

	eff := req.Policy
	cand := &Candidate{Policy: eff}
	if eff.ToolFilter.NoTools {
		return cand, nil
	}

	var (
		tools        []agent.Tool
		effectiveMCP = req.MCPTools
	)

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
		cand.AllowedBuiltins = names
		if len(names) > 0 {
			rb, err := codingtools.NewRestrictedHostBackendWithReadableRoots(cwd, true, eff.ReadableRoots)
			if err != nil {
				return nil, err
			}
			base, err := codingtools.NewWithBackend(rb, names)
			if err != nil {
				return nil, err
			}
			tools = append(tools, base...)
		}
		effectiveMCP = mcpclient.FilterReadOnlyTools(req.MCPTools)

	case policy.SandboxDangerFullAccess:
		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, err
		}
		// Unify danger-full-access default built-in tools to all 7 execute tools
		// (read/bash/edit/write/grep/find/ls) across CLI and daemon so explorer
		// subagent intersection retains grep/find/ls.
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
				if err != nil {
					cand.Cleanup()
					return nil, err
				}
				if j != nil {
					cand.Journal = j
					cand.JournalTempDir = tempDir
					cand.JournalOwned = owned
					base = filejournal.Wrap(base, j)
				}
			}
			if req.TreeManager != nil {
				base = orchestrate.WrapParentTools(base, req.TreeManager, cwd)
			}
			tools = append(tools, base...)
		}

	case policy.SandboxWorkspaceWrite:
		if req.OpenJournal != nil {
			j, tempDir, owned, err := req.OpenJournal(cwd)
			if err != nil {
				cand.Cleanup()
				return nil, err
			}
			cand.Journal = j
			cand.JournalTempDir = tempDir
			cand.JournalOwned = owned
		}

		sbPolicy := buildWorkspaceWriteSandboxPolicy(cwd, eff, req.Source, req.ProtectedPaths, cand.Journal, req.ProtectJournalDir, req.FallbackDockerImage)
		norm, err := codingtools.NormalizeSandboxPolicy(sbPolicy)
		if err != nil {
			cand.Cleanup()
			return nil, err
		}
		var runner codingtools.CommandRunner
		if req.SandboxRunner != nil {
			runner, err = req.SandboxRunner(eff, norm)
		} else if eff.SandboxBackend == policy.BackendDocker {
			runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
				Image:     norm.DockerImageRef,
				SessionID: req.SessionID,
			})
		} else {
			runner, err = codingtools.NewOSSandboxRunner(norm)
		}
		if err != nil {
			cand.Cleanup()
			return nil, err
		}
		sb, err := codingtools.NewRestrictedHostBackendWithSandbox(cwd, false, runner, sbPolicy)
		if err != nil {
			_ = runner.Close()
			cand.Cleanup()
			return nil, err
		}
		cand.SandboxBackend = sb
		if b, mErr := json.Marshal(sb.SandboxPolicy()); mErr == nil {
			cand.SandboxPolicyJSON = string(b)
		}
		cand.SandboxImageRef = sb.SandboxPolicy().DockerImageRef

		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			cand.Cleanup()
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			cand.Cleanup()
			return nil, err
		}
		cand.AllowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(sb, names)
			if err != nil {
				cand.Cleanup()
				return nil, err
			}
			if cand.Journal != nil {
				cand.Journal.SetTargetValidator(sb.ResolveAuthorizedWriteTarget)
				base = filejournal.Wrap(base, cand.Journal)
			}
			if req.TreeManager != nil {
				base = orchestrate.WrapParentTools(base, req.TreeManager, cwd)
			}
			tools = append(tools, base...)
		}

	default:
		return nil, fmt.Errorf("toolruntime: unsupported sandbox mode %q", eff.SandboxMode)
	}

	tools = append(tools, effectiveMCP...)
	if len(req.ExtraTools) > 0 {
		tools = append(tools, req.ExtraTools...)
	}
	if (eff.AgentsEnabled || req.EnableSubagents) && req.TreeManager != nil {
		tools = append(tools, req.TreeManager.Tools()...)
	}
	cand.Tools = tools
	return cand, nil
}

func buildWorkspaceWriteSandboxPolicy(
	cwd string,
	eff policy.EffectivePolicy,
	source string,
	protectedPaths []string,
	journal *filejournal.Journal,
	protectJournalDir bool,
	fallbackDockerImage string,
) codingtools.SandboxPolicy {
	var sbPolicy codingtools.SandboxPolicy
	if eff.IsLegacy() && source != "queue" {
		sbPolicy = codingtools.DefaultSandboxPolicy(cwd)
		sbPolicy.AllowNetwork = eff.NetworkAccess
		sbPolicy.ReadableRoots = slices.Clone(eff.ReadableRoots)
	} else {
		sbPolicy = codingtools.WorkspaceWriteSandboxPolicy(cwd, eff.NetworkAccess, eff.ReadableRoots)
	}
	sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, protectedPaths...)
	if protectJournalDir && journal != nil {
		if jDir := strings.TrimSpace(journal.StateDir()); jDir != "" && !slices.Contains(sbPolicy.ProtectedPaths, jDir) {
			sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, jDir)
		}
	}
	if eff.SandboxBackend == policy.BackendDocker {
		img := strings.TrimSpace(eff.SandboxImage)
		if img == "" {
			img = strings.TrimSpace(fallbackDockerImage)
		}
		sbPolicy.DockerImageRef = img
	}
	return sbPolicy
}
