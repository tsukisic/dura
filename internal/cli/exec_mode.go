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
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

func isSandboxModeArg(token string) bool {
	_, err := policy.ParseSandboxMode(token)
	return err == nil
}

func isRetiredLegacyModeArg(token string) bool {
	switch strings.ToLower(strings.TrimSpace(token)) {
	case "host", "readonly", "ro", "sandbox", "container", "docker":
		return true
	default:
		return false
	}
}

type modeRuntime struct {
	processes       *procmanager.Manager
	systemPrompt    string
	effPolicy       *policy.EffectivePolicy
	approvalState   *toolruntime.ApprovalState
	tools           []agent.Tool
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
	if m.treeMgr != nil {
		m.treeMgr.SetJournal(nil)
	}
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
	if m.processes != nil {
		errs = append(errs, m.processes.Stop(context.Background(), "", nil))
	}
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

func newSubagentTreeManagerForPolicy(prov agent.Provider, model, workDir, duraHome string, eff policy.EffectivePolicy, rec *trace.Recorder) *orchestrate.TreeManager {
	pool := orchestrate.NewPool(orchestrate.PoolConfig{
		MaxConcurrency: 4,
		AllowedMode:    codingtools.ModeExecute,
		Trace:          rec,
	})
	treePol := toolruntime.TreeRuntimePolicy(eff, nil)
	return orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Pool:                  pool,
		Provider:              prov,
		Model:                 model,
		WorkDir:               workDir,
		ExtraOptionalDenyRead: codingtools.DuraRuntimeDenyReadPaths(duraHome, ""),
		ParentSandboxMode:     treePol.ParentSandboxMode,
		ParentNetworkAccess:   treePol.ParentNetworkAccess,
		ParentReadableRoots:   treePol.ParentReadableRoots,
		ParentNoBuiltins:      treePol.ParentNoBuiltins,
		MaxDepth:              1,
		Trace:                 rec,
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

func resolvePolicyFromCLI(o options, res *resources.Resources, home string, additionalDirs []string, interactive bool) (policy.ResolvedConfig, error) {
	tf, err := o.buildToolFilter(res)
	if err != nil {
		return policy.ResolvedConfig{}, err
	}
	defaultApproval := policy.ApprovalAuto
	if interactive {
		defaultApproval = policy.ApprovalExternal
	}
	in := policy.ResolveInput{
		HomeDir:               home,
		CWD:                   res.CWD,
		Source:                "cli",
		Resources:             res,
		FlagSandboxMode:       o.sandboxMode,
		FlagApprovalMode:      o.approvalMode,
		DefaultApprovalMode:   defaultApproval,
		NonInteractive:        !interactive,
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

func (h *toolHost) initRuntimeFromSettings(ctx context.Context, res *resources.Resources, routes *modelRoutes) (policy.ResolvedConfig, error) {
	if h.runtime == nil {
		h.runtime = &modeRuntime{}
	}
	interactive := h.commands != nil && h.commands.interactive
	resolved, err := resolvePolicyFromCLI(h.options, res, h.home, nil, interactive)
	if err != nil {
		return policy.ResolvedConfig{}, err
	}
	eff := resolved.Policy
	if !h.runtimeInitialized || h.runtime.effPolicy == nil {
		effCopy := eff
		h.runtime.effPolicy = &effCopy
		h.runtime.subagents = eff.AgentsEnabled
	} else {
		// On project switch, refresh toolFilter (e.g. trusted project defaultTools) while preserving active mode.
		h.runtime.effPolicy.ToolFilter = eff.ToolFilter
	}
	if !h.runtimeInitialized || h.runtime.approvalState == nil {
		approvalState, err := toolruntime.NewApprovalState(resolved.ApprovalMode)
		if err != nil {
			return policy.ResolvedConfig{}, err
		}
		h.runtime.approvalState = approvalState
	} else {
		// Switching projects clears remembered approvals so prior directory/MCP approvals do not leak,
		// and honors any stricter project-level approvalMode (narrow-only unless --approval was explicit).
		h.runtime.approvalState.ClearMemory()
		if interactive && strings.TrimSpace(h.options.approvalMode) == "" {
			if rawProj, ok := resolved.ProjectSettings["approvalMode"]; ok {
				var projStr string
				if err := json.Unmarshal(rawProj, &projStr); err == nil && strings.TrimSpace(projStr) != "" {
					if projMode, err := policy.ParseApprovalMode(projStr); err == nil &&
						policy.ApprovalStrictnessRank(projMode) > policy.ApprovalStrictnessRank(h.runtime.approvalState.Mode()) {
						if err := h.runtime.approvalState.SetMode(projMode); err != nil {
							return policy.ResolvedConfig{}, err
						}
					}
				}
			}
		}
	}
	if h.runtime.tracePath == "" {
		h.runtime.tracePath = eff.TraceFile
		if h.runtime.tracePath != "" && h.runtime.traceRec == nil {
			rec, err := trace.OpenRecorder(h.runtime.tracePath)
			if err != nil {
				return policy.ResolvedConfig{}, fmt.Errorf("open trace file: %w", err)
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
			h.runtime.treeMgr = newSubagentTreeManagerForPolicy(prov, model, res.CWD, res.Home, *h.runtime.effPolicy, h.runtime.traceRec)
			h.treeMgr = h.runtime.treeMgr
			if h.target != nil {
				if ds := h.target.DurableSession(); ds != nil {
					_ = h.runtime.treeMgr.AttachSession(ds)
				}
			}
		}
	}
	if h.runtime.processes == nil {
		h.runtime.processes = procmanager.New(nil)
		h.runtime.treeMgr.SetProcessManager(h.runtime.processes)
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
		mgr, err := h.discoverMCPManager(ctx, resolved, routes)
		if err != nil {
			return policy.ResolvedConfig{}, err
		}
		h.runtime.mcpDiscovered = true
		h.runtime.mcpManager = mgr
		h.runtime.mcpTools = mgr.Tools()
	}
	h.runtimeInitialized = true
	return resolved, nil
}

func (h *toolHost) buildCandidateHookAdapter(resolved policy.ResolvedConfig, cwd string) (*hooks.CommandAdapter, error) {
	if resolved.HooksConfig.IsEmpty() {
		return nil, nil
	}
	var traceRec *trace.Recorder
	if h.runtime != nil {
		traceRec = h.runtime.traceRec
	}
	return hooks.NewCommandAdapter(resolved.HooksConfig, hooks.WithCWD(cwd), hooks.WithTrace(traceRec))
}

func (h *toolHost) publishHooks(adapter *hooks.CommandAdapter, diags []hooks.Diagnostic) {
	if h.stderr != nil {
		for _, d := range diags {
			_, _ = fmt.Fprintln(h.stderr, d.Error())
		}
	}
	if h.runtime != nil {
		h.runtime.hookAdapter = adapter
		h.runtime.hooksConfigured = true
	}
	var base durablesession.HookMiddleware
	if adapter != nil {
		base = adapter
	}
	var prompter toolruntime.ApprovalPrompter
	if h.approvalPrompter != nil {
		prompter = h.approvalPrompter
	} else if h.ui != nil {
		prompter = toolruntime.NewTUIApprovalPrompter(h.ui)
	}
	var mw durablesession.HookMiddleware
	if h.runtime != nil && h.runtime.approvalState != nil {
		mw = toolruntime.NewApprovalMiddleware(toolruntime.ApprovalMiddlewareConfig{
			Base:        base,
			State:       h.runtime.approvalState,
			Prompter:    prompter,
			SandboxMode: h.currentSandboxMode,
			LookupTool:  h.lookupTool,
		})
	} else if base != nil {
		mw = base
	}
	if h.target != nil {
		h.target.SetHooks(mw)
	}
	if h.runtime != nil && h.runtime.treeMgr != nil {
		h.runtime.treeMgr.SetHooks(mw)
	}
}

func reservedBuiltinToolNames() []string {
	return toolruntime.ReservedBuiltinToolNames()
}

func (h *toolHost) discoverMCPManager(ctx context.Context, resolved policy.ResolvedConfig, routes *modelRoutes) (*mcpclient.Manager, error) {
	serverConfigs := resolved.MCPServers
	mgr, err := mcpclient.NewManager(ctx, serverConfigs, mcpclient.WithReservedToolNames(reservedBuiltinToolNames()...))
	if err != nil {
		return nil, err
	}
	for _, d := range resolved.MCPDiagnostics {
		mgr.AddDiagnostic(d)
	}

	mcpURL := resolved.Policy.MCPURL
	tokenEnv := resolved.Policy.MCPTokenEnv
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
		// Automatic same-origin /mcp discovery is limited to local loopback endpoints
		// (404 silently skipped); non-loopback third-party endpoints are never probed
		// or implicitly trusted.
		if reg := routes.registry.Load(); reg != nil {
			if model, err := reg.Resolve(h.target.Model()); err == nil && model.UsesEndpointProfile() && model.BaseURL != "" && mcpclient.IsLoopbackEndpoint(model.BaseURL) {
				sameOriginEP, epErr := mcpclient.SameOriginEndpoint(model.BaseURL)
				if epErr == nil && !hasConfiguredEndpoint(serverConfigs, sameOriginEP) {
					c, tools, probeErr := mcpclient.ProbeSameOrigin(ctx, model.BaseURL, mcpclient.Config{
						Trusted:     true,
						BearerToken: model.Config().APIKey,
					})
					if probeErr != nil {
						if h.options.verbose {
							_, _ = fmt.Fprintf(h.stderr, "mcp probe (%s): %v\n", model.BaseURL, probeErr)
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
			_, _ = fmt.Fprintln(h.stderr, d.Error())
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

// modeSystemPrompt is called while holding the runtime lock or during project setup.
func (h *toolHost) modeSystemPrompt(res *resources.Resources, cand *toolruntime.Candidate) string {
	var mcpMgr *mcpclient.Manager
	approval := policy.ApprovalAuto
	if h.runtime != nil {
		mcpMgr = h.runtime.mcpManager
		if h.runtime.approvalState != nil {
			approval = h.runtime.approvalState.Mode()
		}
	}
	return toolruntime.AssembleSystemPrompt(res, cand, approval, mcpMgr)
}

func (h *toolHost) sessionProtectedPaths(ctx context.Context, cwd string) ([]string, error) {
	var db, journalDir string
	if h.target != nil {
		db = h.target.Path()
	}
	switch {
	case h.runtime != nil && h.runtime.journal != nil:
		journalDir = h.runtime.journal.StateDir()
	case db != "":
		journalDir, _ = h.journalStateDir(cwd)
	}
	return sandboxfactory.ProtectedPaths(ctx, db, journalDir)
}

func (h *toolHost) openCandidateJournal(cwd string) (*filejournal.Journal, string, bool, error) {
	if h.runtime != nil && h.runtime.journal != nil && h.runtime.journal.CWD() == cwd {
		return h.runtime.journal, "", false, nil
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

func (h *toolHost) currentEffectivePolicy(res *resources.Resources) (policy.EffectivePolicy, error) {
	tf, err := h.options.buildToolFilter(res)
	if err != nil {
		return policy.EffectivePolicy{}, err
	}
	if h.runtime != nil && h.runtime.effPolicy != nil {
		eff := *h.runtime.effPolicy
		eff.ToolFilter = tf
		return eff, nil
	}
	eff := policy.EffectivePolicy{
		Version:       policy.PolicySnapshotVersion,
		SandboxMode:   policy.SandboxWorkspaceWrite,
		AgentsEnabled: true,
		ToolFilter:    tf,
	}
	if h.runtime != nil {
		eff.AgentsEnabled = h.runtime.subagents
	}
	return eff, nil
}

func (h *toolHost) buildCandidatePolicyTools(ctx context.Context, res *resources.Resources, eff policy.EffectivePolicy, enableSubagents bool) (*toolruntime.Candidate, error) {
	if h.options.noTools {
		eff.ToolFilter.NoTools = true
	}
	var (
		mcpTools  []agent.Tool
		treeMgr   *orchestrate.TreeManager
		processes *procmanager.Manager
	)
	if h.runtime != nil {
		mcpTools = h.runtime.mcpTools
		treeMgr = h.runtime.treeMgr
		processes = h.runtime.processes
	}
	protectedPaths, err := h.sessionProtectedPaths(ctx, res.CWD)
	if err != nil {
		return nil, err
	}
	return toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD:               res.CWD,
		Policy:            eff,
		ProtectedPaths:    protectedPaths,
		OptionalDenyRead:  codingtools.DuraRuntimeDenyReadPaths(res.Home, ""),
		ProtectJournalDir: true,
		TreeManager:       treeMgr,
		Processes:         processes,
		RootSessionID:     treeMgr.RootSessionID,
		EnableSubagents:   enableSubagents,
		MCPTools:          mcpTools,
		OpenJournal:       h.openCandidateJournal,
		SandboxRunner:     h.sandboxRunnerFactory,
	})
}

func (h *toolHost) commitCandidateLocked(cand *toolruntime.Candidate, res *resources.Resources, routes *modelRoutes) *codingtools.RestrictedHostBackend {
	if h.runtime == nil {
		h.runtime = &modeRuntime{}
	}
	var prevSandbox policy.SandboxMode
	if h.runtime.effPolicy != nil {
		prevSandbox = h.runtime.effPolicy.SandboxMode
	}
	oldBackend := h.runtime.sandboxBackend
	effCopy := cand.Policy
	h.runtime.effPolicy = &effCopy
	h.runtime.tools = slices.Clone(cand.Tools)
	if prevSandbox != "" && prevSandbox != effCopy.SandboxMode && h.runtime.approvalState != nil {
		h.runtime.approvalState.ClearMemory()
	}
	backend, journal, journalTempDir, journalOwned := cand.TakeResources()
	h.runtime.sandboxBackend = backend
	if journal != nil {
		if journalOwned {
			h.runtime.resetJournal()
			h.runtime.journalTempDir = journalTempDir
		}
		h.runtime.journal = journal
	}
	if h.runtime.treeMgr != nil {
		h.runtime.treeMgr.SetJournal(h.runtime.journal)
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
		toolruntime.SyncTreeManager(h.runtime.treeMgr, prov, model, cwd, effCopy, cand.AllowedBuiltins, h.runtime.mcpTools)
	}
	return oldBackend
}

func (h *toolHost) buildModeTools(ctx context.Context, res *resources.Resources, routes *modelRoutes) ([]agent.Tool, error) {
	if h.options.noTools {
		return nil, nil
	}
	eff, err := h.currentEffectivePolicy(res)
	if err != nil {
		return nil, err
	}
	enableSubagents := eff.AgentsEnabled || (h.runtime != nil && h.runtime.subagents)
	cand, err := h.buildCandidatePolicyTools(ctx, res, eff, enableSubagents)
	if err != nil {
		return nil, err
	}
	oldBackend := h.commitCandidateLocked(cand, res, routes)
	if oldBackend != nil {
		_ = oldBackend.Close()
	}
	return cand.Tools, nil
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

func (h *toolHost) currentSandboxMode() policy.SandboxMode {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime != nil && h.runtime.effPolicy != nil && h.runtime.effPolicy.SandboxMode != "" {
		return h.runtime.effPolicy.SandboxMode
	}
	return policy.SandboxWorkspaceWrite
}

func (h *toolHost) currentApprovalMode() policy.ApprovalMode {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime != nil && h.runtime.approvalState != nil {
		return h.runtime.approvalState.Mode()
	}
	return policy.ApprovalAuto
}

func (h *toolHost) setApprovalMode(mode policy.ApprovalMode) error {
	h.mu.Lock()
	if h.runtime == nil {
		h.runtime = &modeRuntime{}
	}
	if h.runtime.approvalState == nil {
		st, err := toolruntime.NewApprovalState(mode)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		h.runtime.approvalState = st
		adapter := h.runtime.hookAdapter
		h.mu.Unlock()
		h.publishHooks(adapter, nil)
		return nil
	}
	defer h.mu.Unlock()
	if err := h.runtime.approvalState.SetMode(mode); err != nil {
		return err
	}
	h.runtime.systemPrompt = toolruntime.UpdatePromptApproval(h.runtime.systemPrompt, mode)
	if h.target != nil && h.runtime.systemPrompt != "" {
		h.target.SetSystemPrompt(h.runtime.systemPrompt)
	}
	return nil
}

func (h *toolHost) lookupTool(name string) agent.Tool {
	h.mu.Lock()
	var tools, mcpTools []agent.Tool
	if h.runtime != nil {
		tools = slices.Clone(h.runtime.tools)
		mcpTools = slices.Clone(h.runtime.mcpTools)
	}
	h.mu.Unlock()
	for _, tl := range tools {
		if tl != nil && tl.Spec().Name == name {
			return tl
		}
	}
	for _, tl := range mcpTools {
		if tl != nil && tl.Spec().Name == name {
			return tl
		}
	}
	return nil
}

func (h *toolHost) formatPolicySummary() string {
	return fmt.Sprintf("%s approval=%s", h.currentEffectivePolicySnapshot().FormatSummary(), h.currentApprovalMode())
}

func (h *toolHost) currentEffectivePolicySnapshot() policy.EffectivePolicy {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime != nil && h.runtime.effPolicy != nil {
		return *h.runtime.effPolicy
	}
	eff := policy.EffectivePolicy{
		Version:       policy.PolicySnapshotVersion,
		SandboxMode:   policy.SandboxWorkspaceWrite,
		AgentsEnabled: true,
	}
	if h.runtime != nil {
		eff.AgentsEnabled = h.runtime.subagents
	}
	return eff
}

func (h *toolHost) statusBadge() string {
	return "[" + string(h.currentSandboxMode()) + "]"
}

func (h *toolHost) modeCommand(ctx context.Context, args string) (string, error) {
	if strings.TrimSpace(args) == "" {
		return h.formatPolicySummary(), nil
	}
	patch, err := policy.ParseModePatch(args)
	if err != nil {
		return "", err
	}
	if patch.IsEmpty() {
		return h.formatPolicySummary(), nil
	}
	if patch.HasExecutionChanges() {
		if _, err := h.applyPolicyPatch(ctx, patch); err != nil {
			return "", err
		}
	}
	if patch.ApprovalMode != nil {
		if err := h.setApprovalMode(*patch.ApprovalMode); err != nil {
			return "", err
		}
	}
	return h.formatPolicySummary(), nil
}

func (h *toolHost) switchPolicyMode(ctx context.Context, rawMode string) (string, error) {
	sm, err := policy.ParseSandboxMode(rawMode)
	if err != nil {
		return "", err
	}
	nextPol, err := h.applyPolicyPatch(ctx, policy.PolicyPatch{SandboxMode: &sm})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("mode=%s", nextPol.StoredModeString()), nil
}

func (h *toolHost) applyPolicyPatch(ctx context.Context, patch policy.PolicyPatch) (policy.EffectivePolicy, error) {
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

	basePol := h.currentEffectivePolicySnapshot()
	nextPol, err := basePol.WithPolicyPatch(patch)
	if err != nil {
		return policy.EffectivePolicy{}, err
	}
	tf, err := h.options.buildToolFilter(res)
	if err != nil {
		return policy.EffectivePolicy{}, err
	}
	nextPol.ToolFilter = tf

	// Phase 1: Build and verify candidate backend/runner/tools OUTSIDE turnAdmissionMu.
	// On failure, clean candidate only — never touch live runtime or old runner.
	cand, err := h.buildCandidatePolicyTools(ctx, res, nextPol, nextPol.AgentsEnabled)
	if err != nil {
		return policy.EffectivePolicy{}, err
	}
	defer cand.Cleanup()

	commitUnderLock := func(activeOrParked bool) error {
		if activeOrParked {
			return fmt.Errorf("%w: cannot switch execution mode while a turn is active or parked", sdk.ErrBusy)
		}
		h.mu.Lock()
		if h.runtime == nil {
			h.runtime = &modeRuntime{}
		}
		release, err := toolruntime.BeginProcessPolicySwitch(ctx, h.runtime.processes, h.runtime.treeMgr.RootSessionID(), basePol, cand)
		if err != nil {
			h.mu.Unlock()
			return err
		}
		defer release()
		var (
			drained <-chan struct{}
			setErr  error
		)
		if c != nil {
			c.modelControlMu.Lock()
			execution := c.routes.execution()
			system := h.modeSystemPrompt(res, cand)
			if h.target != nil {
				drained, setErr = h.target.SetExecution(execution, system, cand.Tools)
			}
			if setErr == nil {
				h.runtime.systemPrompt = system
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
		h.runtime.subagents = nextPol.AgentsEnabled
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
			return policy.EffectivePolicy{}, err
		}
	} else {
		if err := commitUnderLock(false); err != nil {
			return policy.EffectivePolicy{}, err
		}
	}
	return nextPol, nil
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
		out.WriteString("(no --trace-file configured; use this trace_id to query CapGate /admin/traces/" + traceID + ")")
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
