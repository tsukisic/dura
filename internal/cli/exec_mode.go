package cli

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

type execMode string

const (
	execModeHost      execMode = "host"
	execModeReadOnly  execMode = "readonly"
	execModeSandbox   execMode = "sandbox"
	execModeContainer execMode = "container"
)

func parseExecMode(raw string) (execMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "host":
		return execModeHost, nil
	case "readonly", "ro":
		return execModeReadOnly, nil
	case "sandbox":
		return execModeSandbox, nil
	case "container":
		return execModeContainer, nil
	default:
		return "", fmt.Errorf("unknown exec mode %q (use host, readonly, sandbox, or container)", raw)
	}
}

func isExecModeArg(token string) bool {
	switch strings.ToLower(strings.TrimSpace(token)) {
	case "host", "readonly", "ro", "sandbox", "container",
		"read-only", "workspace-write", "danger-full-access":
		return true
	default:
		return false
	}
}

func execModeFromPolicy(p policy.EffectivePolicy) execMode {
	switch p.SandboxMode {
	case policy.SandboxReadOnly:
		return execModeReadOnly
	case policy.SandboxDangerFullAccess:
		return execModeHost
	case policy.SandboxWorkspaceWrite:
		if p.SandboxBackend == policy.BackendDocker {
			return execModeContainer
		}
		return execModeSandbox
	default:
		return execModeSandbox
	}
}

func legacyPolicyFromExecMode(m execMode, sandboxImage string, agentsEnabled bool) policy.EffectivePolicy {
	leg := string(m)
	if leg == "" {
		leg = string(execModeHost)
	}
	p, err := policy.LegacyFromExecMode(leg, sandboxImage, agentsEnabled)
	if err != nil {
		return policy.EffectivePolicy{
			Version:        policy.PolicySnapshotVersion,
			LegacyExecMode: "host",
			SandboxMode:    policy.SandboxDangerFullAccess,
			SandboxBackend: policy.BackendOS,
			AgentsEnabled:  agentsEnabled,
		}
	}
	return p
}

type modeRuntime struct {
	mode            execMode
	effPolicy       *policy.EffectivePolicy
	sandboxImage    string
	sandboxBackend  *codingtools.RestrictedHostBackend
	journal         *filejournal.Journal
	journalTempDir  string
	mcpManager      *mcpclient.Manager
	mcpTools        []agent.Tool
	mcpDiscovered   bool
	tracePath       string
	traceRec        *trace.Recorder
	pool            *orchestrate.Pool
	treeMgr         *orchestrate.TreeManager
	subagents       bool
	hookAdapter     *hooks.CommandAdapter
	hooksConfigured bool
}

func (m *modeRuntime) resetJournal() {
	if m == nil {
		return
	}
	if m.journalTempDir != "" {
		_ = os.RemoveAll(m.journalTempDir)
		m.journalTempDir = ""
	}
	m.journal = nil
}

func (m *modeRuntime) close() error {
	return m.closeWithDrain(nil)
}

func (m *modeRuntime) closeWithDrain(drained <-chan struct{}) error {
	if m == nil {
		return nil
	}
	if drained != nil {
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-drained:
			timer.Stop()
		case <-timer.C:
		}
	}
	var errs []error
	if m.sandboxBackend != nil {
		errs = append(errs, m.sandboxBackend.Close())
		m.sandboxBackend = nil
	}
	if m.mcpManager != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		errs = append(errs, m.mcpManager.Close(closeCtx))
		cancel()
		m.mcpManager = nil
	}
	m.mcpTools = nil
	m.mcpDiscovered = false
	m.resetJournal()
	if m.traceRec != nil {
		errs = append(errs, m.traceRec.Close())
		m.traceRec = nil
	}
	return errors.Join(errs...)
}

func resolveSetting(flagVal string, res *resources.Resources, key string) string {
	if flagVal != "" {
		return flagVal
	}
	return stringSetting(res, key)
}

func resolveExecMode(flagVal string, res *resources.Resources) (execMode, error) {
	return parseExecMode(resolveSetting(flagVal, res, "execMode"))
}

func newSubagentTreeManager(prov agent.Provider, model, workDir string, mode execMode, rec *trace.Recorder) *orchestrate.TreeManager {
	pool := orchestrate.NewPool(orchestrate.PoolConfig{
		MaxConcurrency: 4,
		AllowedMode:    codingtools.ModeExecute,
		Trace:          rec,
	})
	return orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:       pool,
		Provider:   prov,
		Model:      model,
		WorkDir:    workDir,
		ParentMode: string(mode),
		MaxDepth:   1,
		Trace:      rec,
	})
}

func newSubagentTreeManagerForPolicy(prov agent.Provider, model, workDir string, eff policy.EffectivePolicy, rec *trace.Recorder) *orchestrate.TreeManager {
	pool := orchestrate.NewPool(orchestrate.PoolConfig{
		MaxConcurrency: 4,
		AllowedMode:    codingtools.ModeExecute,
		Trace:          rec,
	})
	schemaVer := 1
	if !eff.IsLegacy() {
		schemaVer = 3
	}
	return orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:                 pool,
		Provider:             prov,
		Model:                model,
		WorkDir:              workDir,
		ParentMode:           eff.StoredModeString(),
		ParentSandboxMode:    string(eff.SandboxMode),
		ParentSandboxBackend: string(eff.SandboxBackend),
		ParentNetworkAccess:  eff.NetworkAccess,
		ParentSandboxImage:   eff.SandboxImage,
		ParentReadableRoots:  eff.ReadableRoots,
		ParentNoBuiltins:     eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
		MaxDepth:             1,
		Trace:                rec,
		EnableV3Roles:        !eff.IsLegacy(),
		SchemaVersion:        schemaVer,
	})
}

func (o options) buildToolFilter(res *resources.Resources) (policy.ToolFilter, error) {
	tf := policy.ToolFilter{
		NoTools:       o.noTools,
		NoBuiltins:    o.noBuiltins,
		ToolsExplicit: o.toolsExplicit,
		ExcludeTools:  splitSelection(o.excludeTools),
	}
	if o.toolsExplicit {
		tf.Tools = splitSelection(o.tools)
	} else if res != nil {
		sel, err := toolSelection(o, res)
		if err != nil {
			return policy.ToolFilter{}, err
		}
		tf.Tools = sel
	}
	return tf, nil
}

func resolvePolicyFromCLI(o options, res *resources.Resources, home string, additionalDirs []string) (policy.ResolvedConfig, error) {
	tf, err := o.buildToolFilter(res)
	if err != nil {
		return policy.ResolvedConfig{}, err
	}
	in := policy.ResolveInput{
		HomeDir:               home,
		CWD:                   res.CWD,
		Source:                "cli",
		Resources:             res,
		FlagSandboxMode:       o.sandboxMode,
		FlagSandboxBackend:    o.sandboxBackend,
		FlagExecMode:          o.execMode,
		FlagSandboxImage:      o.sandboxImage,
		FlagTraceFile:         o.traceFile,
		FlagMCPURL:            o.mcpURL,
		FlagMCPTokenEnv:       o.mcpTokenEnv,
		FlagMCPConfig:         o.mcpConfig,
		FlagHooksConfig:       o.hooksConfig,
		ToolFilter:            tf,
		AdditionalDirectories: additionalDirs,
	}
	if o.networkAccessExplicit {
		v := o.networkAccess
		in.FlagNetworkAccess = &v
	}
	if o.subagentsExplicit {
		v := o.subagents
		in.FlagSubagents = &v
	} else if o.subagents {
		v := true
		in.FlagSubagents = &v
	}
	return policy.Resolve(in)
}

func (h *toolHost) initRuntimeFromSettings(ctx context.Context, res *resources.Resources, routes *modelRoutes) error {
	if h.runtime == nil {
		h.runtime = &modeRuntime{}
	}
	resolved, err := resolvePolicyFromCLI(h.options, res, h.home, h.additionalDirectories)
	if err != nil {
		return err
	}
	eff := resolved.Policy
	if !h.runtimeInitialized || h.runtime.effPolicy == nil {
		// Preserve pre-set test runtime.mode when caller explicitly initialized runtime.mode without effPolicy.
		if h.runtime.mode != "" && h.options.sandboxMode == "" && h.options.execMode == "" && len(resolved.UserSettings) == 0 {
			leg := legacyPolicyFromExecMode(h.runtime.mode, h.runtime.sandboxImage, h.runtime.subagents || h.options.subagents)
			leg.ToolFilter = eff.ToolFilter
			leg.ReadableRoots = eff.ReadableRoots
			eff = leg
		}
		effCopy := eff
		h.runtime.effPolicy = &effCopy
		h.runtime.mode = execModeFromPolicy(eff)
		h.runtime.sandboxImage = eff.SandboxImage
		h.runtime.subagents = eff.AgentsEnabled
	} else {
		// On project switch, refresh toolFilter (e.g. trusted project defaultTools) while preserving active mode.
		h.runtime.effPolicy.ToolFilter = eff.ToolFilter
		if h.runtime.sandboxImage == "" {
			h.runtime.sandboxImage = eff.SandboxImage
			h.runtime.effPolicy.SandboxImage = eff.SandboxImage
		}
	}
	if h.runtime.tracePath == "" {
		h.runtime.tracePath = eff.TraceFile
		if h.runtime.tracePath != "" && h.runtime.traceRec == nil {
			rec, err := trace.OpenRecorder(h.runtime.tracePath)
			if err != nil {
				return fmt.Errorf("open trace file: %w", err)
			}
			h.runtime.traceRec = rec
		}
	}
	if h.runtime.treeMgr == nil {
		if h.treeMgr != nil {
			h.runtime.treeMgr = h.treeMgr
		} else {
			model := ""
			if h.target != nil {
				model = h.target.Model()
			}
			var prov agent.Provider
			if routes != nil {
				prov = routes.execution()
			}
			h.runtime.treeMgr = newSubagentTreeManagerForPolicy(prov, model, res.CWD, *h.runtime.effPolicy, h.runtime.traceRec)
			h.treeMgr = h.runtime.treeMgr
			if h.target != nil {
				if ds := h.target.DurableSession(); ds != nil {
					_ = h.runtime.treeMgr.AttachSession(ds)
				}
			}
		}
	}
	if h.runtime.pool == nil {
		h.runtime.pool = h.runtime.treeMgr.Pool()
	} else if h.runtime.treeMgr.Pool() != h.runtime.pool {
		h.runtime.treeMgr.SetPool(h.runtime.pool)
	}
	h.runtime.treeMgr.SetTrace(h.runtime.traceRec)
	if h.target != nil {
		h.target.SetTrace(h.runtime.traceRec)
	}
	if !h.runtime.mcpDiscovered && !h.options.offline && !h.options.noTools {
		mgr, err := h.discoverMCPManager(ctx, res, routes)
		if err != nil {
			return err
		}
		h.runtime.mcpDiscovered = true
		h.runtime.mcpManager = mgr
		h.runtime.mcpTools = mgr.Tools()
	}
	h.runtimeInitialized = true
	return nil
}

func (h *toolHost) buildCandidateHookAdapter(res *resources.Resources) (*hooks.CommandAdapter, []hooks.Diagnostic, error) {
	hookCfg, hookDiags, err := loadHooksConfig(res, h.options)
	if err != nil {
		return nil, nil, err
	}
	var adapter *hooks.CommandAdapter
	if !hookCfg.IsEmpty() {
		var traceRec *trace.Recorder
		if h.runtime != nil {
			traceRec = h.runtime.traceRec
		}
		adapter, err = hooks.NewCommandAdapter(hookCfg, hooks.WithCWD(res.CWD), hooks.WithTrace(traceRec))
		if err != nil {
			return nil, nil, err
		}
	}
	return adapter, hookDiags, nil
}

func (h *toolHost) publishHooks(adapter *hooks.CommandAdapter, diags []hooks.Diagnostic) {
	if h.stderr != nil {
		for _, d := range diags {
			fmt.Fprintln(h.stderr, d.Error())
		}
	}
	if h.runtime != nil {
		h.runtime.hookAdapter = adapter
		h.runtime.hooksConfigured = true
	}
	var mw durablesession.HookMiddleware
	if adapter != nil {
		mw = adapter
	}
	if h.target != nil {
		h.target.SetHooks(mw)
	}
	if h.runtime != nil && h.runtime.treeMgr != nil {
		h.runtime.treeMgr.SetHooks(mw)
	}
}

func reservedBuiltinToolNames() []string {
	names, _ := codingtools.ToolNames(codingtools.ModeExecute)
	names = append(names, "spawn_subagents")
	return append(names, orchestrate.ReservedSubagentToolNames()...)
}

func (h *toolHost) discoverMCPManager(ctx context.Context, res *resources.Resources, routes *modelRoutes) (*mcpclient.Manager, error) {
	serverConfigs, trustDiags, err := loadMCPServerConfigs(res, h.options)
	if err != nil {
		return nil, err
	}
	if len(h.extraMCPServers) > 0 {
		if serverConfigs == nil {
			serverConfigs = make(map[string]mcpclient.Config, len(h.extraMCPServers))
		}
		for name, cfg := range h.extraMCPServers {
			if _, exists := serverConfigs[name]; !exists {
				serverConfigs[name] = cfg
			}
		}
	}

	mgr, err := mcpclient.NewManager(ctx, serverConfigs, mcpclient.WithReservedToolNames(reservedBuiltinToolNames()...))
	if err != nil {
		return nil, err
	}
	for _, d := range trustDiags {
		mgr.AddDiagnostic(d)
	}

	mcpURL := resolveSetting(h.options.mcpURL, res, "mcpUrl")
	tokenEnv := resolveSetting(h.options.mcpTokenEnv, res, "mcpTokenEnv")
	if mcpURL != "" {
		c, err := mcpclient.New(mcpclient.Config{
			Endpoint:    mcpURL,
			Trusted:     true,
			BearerToken: os.Getenv(tokenEnv),
		})
		if err != nil {
			mgr.AddDiagnostic(mcpclient.Diagnostic{Server: mcpURL, Stage: "config", Err: err})
		} else if err := c.Initialize(ctx); err != nil {
			_ = c.Close(context.Background())
			mgr.AddDiagnostic(mcpclient.Diagnostic{Server: mcpURL, Stage: "initialize", Err: err})
		} else if tools, err := c.Tools(ctx); err != nil {
			_ = c.Close(context.Background())
			mgr.AddDiagnostic(mcpclient.Diagnostic{Server: mcpURL, Stage: "list_tools", Err: err})
		} else if err := mgr.AttachClient("mcp-url", c, tools); err != nil {
			_ = c.Close(context.Background())
		}
	} else if routes != nil && h.target != nil {
		// Automatic same-origin /mcp discovery on user-connected endpoints (404 silently skipped).
		if reg := routes.registry.Load(); reg != nil {
			if model, err := reg.Resolve(h.target.Model()); err == nil && model.UsesEndpointProfile() && model.BaseURL != "" {
				sameOriginEP, epErr := mcpclient.SameOriginEndpoint(model.BaseURL)
				if epErr == nil && !hasConfiguredEndpoint(serverConfigs, sameOriginEP) {
					c, tools, probeErr := mcpclient.ProbeSameOrigin(ctx, model.BaseURL, mcpclient.Config{
						Trusted:     true,
						BearerToken: model.Config().APIKey,
					})
					if probeErr != nil {
						if h.options.verbose {
							fmt.Fprintf(h.stderr, "mcp probe (%s): %v\n", model.BaseURL, probeErr)
						}
					} else if c != nil {
						if err := mgr.AttachClient("same-origin", c, tools); err != nil {
							_ = c.Close(context.Background())
						}
					}
				}
			}
		}
	}

	if h.stderr != nil {
		for _, d := range mgr.Diagnostics() {
			fmt.Fprintln(h.stderr, d.Error())
		}
	}
	return mgr, nil
}

func hasConfiguredEndpoint(configs map[string]mcpclient.Config, endpoint string) bool {
	target := strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if target == "" {
		return false
	}
	for _, cfg := range configs {
		if strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/") == target {
			return true
		}
	}
	return false
}

func (h *toolHost) modeSystemPrompt(res *resources.Resources, tools []agent.Tool) string {
	prompt := res.SystemPromptWithReader(defaultCodingPrompt(tools), skillReader(tools))
	if h.runtime != nil && h.runtime.mcpManager != nil {
		if instr := strings.TrimSpace(h.runtime.mcpManager.Instructions()); instr != "" {
			prompt += "\n\n<mcp_instructions>\n" + instr + "\n</mcp_instructions>"
		}
	}
	return prompt
}

func (h *toolHost) ensureFileJournal(cwd string) (*filejournal.Journal, error) {
	if h.runtime.journal != nil && h.runtime.journal.CWD() == cwd {
		return h.runtime.journal, nil
	}
	h.runtime.resetJournal()
	stateDir, ephemeral := h.journalStateDir(cwd)
	j, err := filejournal.Open(cwd, stateDir)
	if err != nil {
		return nil, err
	}
	h.runtime.journal = j
	if ephemeral {
		h.runtime.journalTempDir = stateDir
	}
	return j, nil
}

type modeToolsCandidate struct {
	mode            execMode
	effPolicy       policy.EffectivePolicy
	allowedBuiltins []string
	tools           []agent.Tool
	sandboxBackend  *codingtools.RestrictedHostBackend
	journal         *filejournal.Journal
	journalTempDir  string
	journalOwned    bool
}

func (c *modeToolsCandidate) cleanup() {
	if c == nil {
		return
	}
	if c.sandboxBackend != nil {
		_ = c.sandboxBackend.Close()
		c.sandboxBackend = nil
	}
	if c.journalOwned && c.journalTempDir != "" {
		_ = os.RemoveAll(c.journalTempDir)
		c.journalTempDir = ""
	}
}

func (h *toolHost) sessionProtectedPaths(cwd, journalDir string) []string {
	var paths []string
	if h.target != nil && h.target.Path() != "" {
		db := h.target.Path()
		paths = append(paths,
			db,
			db+"-wal",
			db+"-shm",
			db+".dura-owner.lock",
			db+".name",
			db+".subagents",
		)
	}
	if strings.TrimSpace(journalDir) != "" {
		paths = append(paths, journalDir)
	} else {
		jDir, _ := h.journalStateDir(cwd)
		if jDir != "" {
			paths = append(paths, jDir)
		}
	}
	return paths
}

func (h *toolHost) buildSandboxPolicyFor(res *resources.Resources, eff policy.EffectivePolicy, journalDir string) codingtools.SandboxPolicy {
	var sbPolicy codingtools.SandboxPolicy
	if eff.IsLegacy() {
		sbPolicy = codingtools.DefaultSandboxPolicy(res.CWD)
		sbPolicy.AllowNetwork = eff.NetworkAccess
		sbPolicy.ReadableRoots = append(sbPolicy.ReadableRoots, eff.ReadableRoots...)
	} else {
		sbPolicy = codingtools.WorkspaceWriteSandboxPolicy(res.CWD, eff.NetworkAccess, eff.ReadableRoots)
	}
	sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, h.sessionProtectedPaths(res.CWD, journalDir)...)
	if eff.SandboxBackend == policy.BackendDocker {
		img := eff.SandboxImage
		if img == "" {
			img = resolveSetting(h.options.sandboxImage, res, "sandboxImage")
		}
		if img == "" && h.runtime != nil {
			img = h.runtime.sandboxImage
		}
		sbPolicy.DockerImageRef = img
	}
	return sbPolicy
}

func (h *toolHost) buildSandboxPolicy(res *resources.Resources, mode execMode, journalDir string) codingtools.SandboxPolicy {
	eff := legacyPolicyFromExecMode(mode, "", false)
	if h.runtime != nil && h.runtime.effPolicy != nil {
		eff = *h.runtime.effPolicy
		if mode == execModeContainer {
			eff.SandboxBackend = policy.BackendDocker
		}
	}
	return h.buildSandboxPolicyFor(res, eff, journalDir)
}

func (h *toolHost) openCandidateJournal(cwd string) (*filejournal.Journal, string, bool, error) {
	if h.runtime != nil && h.runtime.journal != nil && h.runtime.journal.CWD() == cwd {
		// Open a fresh handle over the same stateDir so installing a candidate
		// target validator never mutates the live journal before commit.
		j, err := filejournal.Open(cwd, h.runtime.journal.StateDir())
		if err != nil {
			return nil, "", false, err
		}
		return j, "", false, nil
	}
	stateDir, ephemeral := h.journalStateDir(cwd)
	j, err := filejournal.Open(cwd, stateDir)
	if err != nil {
		return nil, "", false, err
	}
	tempDir := ""
	if ephemeral {
		tempDir = stateDir
	}
	return j, tempDir, ephemeral, nil
}

func (h *toolHost) effectivePolicyForMode(res *resources.Resources, target execMode) (policy.EffectivePolicy, error) {
	tf, err := h.options.buildToolFilter(res)
	if err != nil {
		return policy.EffectivePolicy{}, err
	}
	if h.runtime != nil && h.runtime.effPolicy != nil {
		eff := *h.runtime.effPolicy
		if execModeFromPolicy(eff) != target {
			switched, swErr := eff.WithModeSwitch(string(target))
			if swErr != nil {
				return policy.EffectivePolicy{}, swErr
			}
			eff = switched
		}
		eff.ToolFilter = tf
		return eff, nil
	}
	sandboxImage := resolveSetting(h.options.sandboxImage, res, "sandboxImage")
	if sandboxImage == "" && h.runtime != nil {
		sandboxImage = h.runtime.sandboxImage
	}
	subagents := h.options.subagents
	if h.runtime != nil && h.runtime.subagents {
		subagents = true
	}
	eff := legacyPolicyFromExecMode(target, sandboxImage, subagents)
	eff.ToolFilter = tf
	if len(h.additionalDirectories) > 0 {
		if roots, rErr := policy.NormalizeReadableRoots(res.CWD, h.additionalDirectories); rErr == nil {
			eff.ReadableRoots = roots
		}
	}
	return eff, nil
}

func (h *toolHost) buildCandidateModeTools(ctx context.Context, res *resources.Resources, target execMode) (*modeToolsCandidate, error) {
	eff, err := h.effectivePolicyForMode(res, target)
	if err != nil {
		return nil, err
	}
	return h.buildCandidatePolicyTools(ctx, res, eff)
}

func (h *toolHost) buildCandidatePolicyTools(ctx context.Context, res *resources.Resources, eff policy.EffectivePolicy) (*modeToolsCandidate, error) {
	target := execModeFromPolicy(eff)
	cand := &modeToolsCandidate{mode: target, effPolicy: eff}
	if h.options.noTools || eff.ToolFilter.NoTools {
		return cand, nil
	}
	var (
		mcpTools  []agent.Tool
		treeMgr   *orchestrate.TreeManager
		subagents bool
	)
	if h.runtime != nil {
		mcpTools = h.runtime.mcpTools
		treeMgr = h.runtime.treeMgr
		subagents = h.runtime.subagents
	}
	if eff.AgentsEnabled {
		subagents = true
	}

	var tools []agent.Tool
	switch eff.SandboxMode {
	case policy.SandboxDangerFullAccess:
		allExec := []string{"read", "bash", "edit", "write", "grep", "find", "ls"}
		defaults := []string{"read", "bash", "edit", "write"}
		names, err := policy.FilterBuiltinToolNames(allExec, defaults, eff.ToolFilter)
		if err != nil {
			return nil, err
		}
		cand.allowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.New(res.CWD, names)
			if err != nil {
				return nil, err
			}
			j, tempDir, owned, err := h.openCandidateJournal(res.CWD)
			if err != nil {
				return nil, err
			}
			cand.journal = j
			cand.journalTempDir = tempDir
			cand.journalOwned = owned
			base = filejournal.Wrap(base, j)
			base = orchestrate.WrapParentTools(base, treeMgr, res.CWD)
			tools = append(tools, base...)
		}
		tools = append(tools, mcpTools...)
	case policy.SandboxReadOnly:
		allRO, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allRO, allRO, eff.ToolFilter)
		if err != nil {
			return nil, err
		}
		cand.allowedBuiltins = names
		if len(names) > 0 {
			var roBackend *codingtools.RestrictedHostBackend
			if len(eff.ReadableRoots) == 0 {
				roBackend, err = codingtools.NewRestrictedHostBackend(res.CWD, true)
			} else {
				roBackend, err = codingtools.NewRestrictedHostBackendWithReadableRoots(res.CWD, true, eff.ReadableRoots)
			}
			if err != nil {
				return nil, err
			}
			base, err := codingtools.NewWithBackend(roBackend, names)
			if err != nil {
				return nil, err
			}
			tools = append(tools, base...)
		}
		for _, t := range mcpTools {
			if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
				tools = append(tools, t)
			}
		}
	case policy.SandboxWorkspaceWrite:
		j, tempDir, owned, err := h.openCandidateJournal(res.CWD)
		if err != nil {
			return nil, err
		}
		cand.journal = j
		cand.journalTempDir = tempDir
		cand.journalOwned = owned

		sbPolicy := h.buildSandboxPolicyFor(res, eff, j.StateDir())
		norm, err := codingtools.NormalizeSandboxPolicy(sbPolicy)
		if err != nil {
			cand.cleanup()
			return nil, err
		}
		var runner codingtools.CommandRunner
		if h.sandboxRunnerFactory != nil {
			runner, err = h.sandboxRunnerFactory(target, norm)
		} else if eff.SandboxBackend == policy.BackendDocker {
			sessionID := ""
			if h.target != nil && h.target.Path() != "" {
				sessionID = strings.TrimSuffix(filepath.Base(h.target.Path()), ".sqlite")
			}
			runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
				Image:     norm.DockerImageRef,
				SessionID: sessionID,
			})
		} else {
			runner, err = codingtools.NewOSSandboxRunner(norm)
		}
		if err != nil {
			cand.cleanup()
			return nil, err
		}
		sandboxBackend, err := codingtools.NewRestrictedHostBackendWithSandbox(res.CWD, false, runner, sbPolicy)
		if err != nil {
			_ = runner.Close()
			cand.cleanup()
			return nil, err
		}
		cand.sandboxBackend = sandboxBackend

		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			cand.cleanup()
			return nil, err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			cand.cleanup()
			return nil, err
		}
		cand.allowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(sandboxBackend, names)
			if err != nil {
				cand.cleanup()
				return nil, err
			}
			j.SetTargetValidator(sandboxBackend.ResolveAuthorizedWriteTarget)
			base = filejournal.Wrap(base, j)
			base = orchestrate.WrapParentTools(base, treeMgr, res.CWD)
			tools = append(tools, base...)
		}
		tools = append(tools, mcpTools...)
	default:
		return nil, fmt.Errorf("unknown sandbox mode %q", eff.SandboxMode)
	}

	if subagents && treeMgr != nil {
		tools = append(tools, treeMgr.Tools()...)
	}
	cand.tools = tools
	return cand, nil
}

func (h *toolHost) commitCandidateLocked(cand *modeToolsCandidate, res *resources.Resources, routes *modelRoutes) *codingtools.RestrictedHostBackend {
	if h.runtime == nil {
		h.runtime = &modeRuntime{mode: execModeHost}
	}
	oldBackend := h.runtime.sandboxBackend
	h.runtime.mode = cand.mode
	effCopy := cand.effPolicy
	h.runtime.effPolicy = &effCopy
	h.runtime.sandboxBackend = cand.sandboxBackend
	cand.sandboxBackend = nil
	if cand.journal != nil {
		if cand.journalOwned {
			h.runtime.resetJournal()
			h.runtime.journalTempDir = cand.journalTempDir
			cand.journalTempDir = ""
			cand.journalOwned = false
		}
		h.runtime.journal = cand.journal
	}
	if h.runtime.treeMgr != nil {
		var prov agent.Provider
		if routes != nil {
			prov = routes.execution()
		}
		model := ""
		if h.target != nil {
			model = h.target.Model()
		}
		cwd := ""
		if res != nil {
			cwd = res.CWD
		}
		childMCP := h.runtime.mcpTools
		if effCopy.SandboxMode == policy.SandboxReadOnly {
			var roOnly []agent.Tool
			for _, t := range childMCP {
				if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
					roOnly = append(roOnly, t)
				}
			}
			childMCP = roOnly
		}
		h.runtime.treeMgr.UpdateConfig(prov, model, effCopy.StoredModeString(), cwd, childMCP)
		schemaVer := 1
		if !effCopy.IsLegacy() {
			schemaVer = 3
		}
		h.runtime.treeMgr.UpdateRuntimePolicy(orchestrate.TreeRuntimePolicy{
			ParentMode:           effCopy.StoredModeString(),
			ParentSandboxMode:    string(effCopy.SandboxMode),
			ParentSandboxBackend: string(effCopy.SandboxBackend),
			ParentNetworkAccess:  effCopy.NetworkAccess,
			ParentSandboxImage:   effCopy.SandboxImage,
			ParentReadableRoots:  effCopy.ReadableRoots,
			ParentAllowedTools:   cand.allowedBuiltins,
			ParentNoBuiltins:     effCopy.ToolFilter.NoBuiltins || effCopy.ToolFilter.NoTools,
			EnableV3Roles:        !effCopy.IsLegacy(),
			SchemaVersion:        schemaVer,
		})
	}
	return oldBackend
}

func (h *toolHost) buildModeTools(ctx context.Context, res *resources.Resources, routes *modelRoutes) ([]agent.Tool, error) {
	if h.options.noTools {
		return nil, nil
	}
	mode := execModeHost
	if h.runtime != nil && h.runtime.mode != "" {
		mode = h.runtime.mode
	}
	cand, err := h.buildCandidateModeTools(ctx, res, mode)
	if err != nil {
		return nil, err
	}
	oldBackend := h.commitCandidateLocked(cand, res, routes)
	if oldBackend != nil {
		_ = oldBackend.Close()
	}
	return cand.tools, nil
}

// journalStateDir derives a deterministic state directory per persisted durable
// session path so SIGKILL restarts locate the same single-file pre-image journal.
func (h *toolHost) journalStateDir(cwd string) (dir string, ephemeral bool) {
	if h.target != nil && h.target.Path() != "" {
		sum := sha256.Sum256([]byte(h.target.Path() + "\x00" + cwd))
		return filepath.Join(h.home, "journals", hex.EncodeToString(sum[:8])), false
	}
	sum := sha256.Sum256([]byte(cwd))
	return filepath.Join(h.home, "journals", "mem-"+hex.EncodeToString(sum[:4])+"-"+rand.Text()[:8]), true
}

func (h *toolHost) currentMode() execMode {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime == nil || h.runtime.mode == "" {
		return execModeHost
	}
	return h.runtime.mode
}

func (h *toolHost) currentACPModeID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime != nil && h.runtime.effPolicy != nil {
		return h.runtime.effPolicy.ACPModeID()
	}
	mode := execModeHost
	if h.runtime != nil && h.runtime.mode != "" {
		mode = h.runtime.mode
	}
	return legacyPolicyFromExecMode(mode, "", false).ACPModeID()
}

func (h *toolHost) statusBadge() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime != nil && h.runtime.effPolicy != nil {
		return "[" + h.runtime.effPolicy.StoredModeString() + "]"
	}
	if h.runtime != nil && h.runtime.mode != "" {
		return "[" + string(h.runtime.mode) + "]"
	}
	return "[" + string(policy.SandboxWorkspaceWrite) + "]"
}

func (h *toolHost) modeCommand(ctx context.Context, args string) (string, error) {
	fields := strings.Fields(args)
	if len(fields) == 0 {
		h.mu.Lock()
		rt := h.runtime
		h.mu.Unlock()
		if rt == nil {
			return "mode=workspace-write", nil
		}
		if rt.effPolicy != nil {
			return fmt.Sprintf("mode=%s", rt.effPolicy.StoredModeString()), nil
		}
		return fmt.Sprintf("mode=%s", rt.mode), nil
	}
	return h.switchPolicyMode(ctx, fields[0])
}

func (h *toolHost) switchExecMode(ctx context.Context, target execMode) (string, error) {
	return h.switchPolicyMode(ctx, string(target))
}

func (h *toolHost) switchPolicyMode(ctx context.Context, rawMode string) (string, error) {
	c := h.commands
	var res *resources.Resources
	if c != nil {
		c.mu.RLock()
		res = c.res
		c.mu.RUnlock()
	}
	if res == nil {
		res = &resources.Resources{CWD: h.cwd}
	}

	h.mu.Lock()
	var basePol policy.EffectivePolicy
	if h.runtime != nil && h.runtime.effPolicy != nil {
		basePol = *h.runtime.effPolicy
	} else {
		cur := execModeHost
		if h.runtime != nil && h.runtime.mode != "" {
			cur = h.runtime.mode
		}
		sub := h.options.subagents
		if h.runtime != nil && h.runtime.subagents {
			sub = true
		}
		basePol = legacyPolicyFromExecMode(cur, h.options.sandboxImage, sub)
	}
	h.mu.Unlock()

	nextPol, err := basePol.WithModeSwitch(rawMode)
	if err != nil {
		return "", err
	}
	tf, err := h.options.buildToolFilter(res)
	if err != nil {
		return "", err
	}
	nextPol.ToolFilter = tf

	// Phase 1: Build and verify candidate backend/runner/tools OUTSIDE turnAdmissionMu.
	// On failure, clean candidate only — never touch live runtime or old runner.
	cand, err := h.buildCandidatePolicyTools(ctx, res, nextPol)
	if err != nil {
		return "", err
	}
	defer cand.cleanup()

	commitUnderLock := func(activeOrParked bool) error {
		if activeOrParked {
			return fmt.Errorf("%w: cannot switch execution mode while a turn is active or parked", sdk.ErrBusy)
		}
		h.mu.Lock()
		if h.runtime == nil {
			h.runtime = &modeRuntime{mode: execModeHost}
		}
		var (
			drained <-chan struct{}
			setErr  error
		)
		if c != nil {
			c.modelControlMu.Lock()
			execution := c.routes.execution()
			system := h.modeSystemPrompt(res, cand.tools)
			if h.target != nil {
				drained, setErr = h.target.SetExecution(execution, system, cand.tools)
			}
			c.modelControlMu.Unlock()
		}
		if setErr != nil {
			h.mu.Unlock()
			return setErr
		}
		var routes *modelRoutes
		if c != nil {
			routes = c.routes
		}
		oldBackend := h.commitCandidateLocked(cand, res, routes)
		h.mu.Unlock()

		if drained != nil {
			timer := time.NewTimer(5 * time.Second)
			select {
			case <-drained:
				timer.Stop()
			case <-timer.C:
			}
		}
		if oldBackend != nil {
			_ = oldBackend.Close()
		}
		return nil
	}

	// Phase 2: Acquire shared per-session turnAdmissionMu so no new turn can enter
	// while verifying !hasActiveOrParkedGeneration(), committing SetExecution, and
	// closing the previous runner.
	if h.target != nil {
		if err := h.target.WithTurnAdmissionLock(commitUnderLock); err != nil {
			return "", err
		}
	} else {
		if err := commitUnderLock(false); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("mode=%s", nextPol.StoredModeString()), nil
}

func (h *toolHost) traceCommand(args string) (string, error) {
	h.mu.Lock()
	tracePath := ""
	if h.runtime != nil {
		tracePath = h.runtime.tracePath
	}
	h.mu.Unlock()

	traceID := strings.TrimSpace(args)
	if traceID == "" && h.target != nil {
		traceID = h.target.TraceID()
	}
	var out strings.Builder
	if traceID != "" {
		fmt.Fprintf(&out, "trace_id=%s\n", traceID)
	}
	if tracePath == "" {
		if traceID == "" {
			return "no active trace_id and no --trace-file configured", nil
		}
		out.WriteString("(no --trace-file configured; use this trace_id to query gateway /admin/traces/" + traceID + ")")
		return out.String(), nil
	}
	events, err := trace.ReadFile(tracePath, trace.Filter{TraceID: traceID})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			out.WriteString("no trace events recorded yet")
			return out.String(), nil
		}
		return "", err
	}
	if err := trace.Format(&out, events); err != nil {
		return "", err
	}
	return strings.TrimRight(out.String(), "\n"), nil
}

func stringSetting(res *resources.Resources, key string) string {
	if res == nil || res.Settings == nil {
		return ""
	}
	raw, ok := res.Settings[key]
	if !ok {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func boolSetting(res *resources.Resources, key string) bool {
	if res == nil || res.Settings == nil {
		return false
	}
	raw, ok := res.Settings[key]
	if !ok {
		return false
	}
	var b bool
	return json.Unmarshal(raw, &b) == nil && b
}
