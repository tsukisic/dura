package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

// SessionOpenParams configures opening or creating a managed durable session.
type SessionOpenParams struct {
	projectTrusted, networkAccess, subagents *bool
	SessionID                                string
	SessionDB                                string
	JournalDir                               string
	CWD                                      string
	Source                                   string // "acp" | "queue" | ""
	ExecMode                                 string
	Model                                    string
	System                                   string
	MCPServers                               []acp.MCPServerConfig
	AdditionalDirectories                    []string
	// ClientCapabilities is what the ACP connection declared during initialize;
	// it decides which interactive tools the session exposes to the model.
	ClientCapabilities  acp.ClientCapabilities
	Policy              *policy.EffectivePolicy
	Owner               *durable.OwnerHandle
	AcknowledgedIntents map[string]bool
	EnableSubagents     bool
	ExtraTools          []agent.Tool

	// interaction is the live approval/bridge state of this session. It is
	// created by OpenSession and threaded into catalog builds of the same open.
	interaction         *acpInteractionState
	approvalMode        string
	defaultApprovalMode policy.ApprovalMode
	approvalStore       *Store
}

// errPolicyVersionConflict is returned when a prepared policy switch loses a
// race against another committed policy switch on the same session.
var errPolicyVersionConflict = errors.New("daemon: concurrent policy update conflict")

// ErrExecutionCatalogInconsistent is returned when rolling back a live
// execution catalog after a durable policy persistence failure also fails,
// leaving the in-memory session tainted and closed to prevent further use.
var ErrExecutionCatalogInconsistent = errors.New("daemon: execution catalog rollback failed; session tainted and closed")

// PreparedModeSwitch holds a pre-built candidate execution runtime constructed
// outside turnAdmissionMu so build failures leave live state and daemon.db untouched.
type PreparedModeSwitch struct {
	Mode                 string
	SandboxPolicyJSON    string
	PolicyJSON           string
	Tools                []agent.Tool
	System               string
	effPolicy            policy.EffectivePolicy
	cand                 *toolruntime.Candidate
	basePolicyVersion    uint64
	hasBasePolicyVersion bool
}

// Cleanup releases candidate resources if the switch was not committed.
func (p *PreparedModeSwitch) Cleanup() {
	if p == nil || p.cand == nil {
		return
	}
	p.cand.Cleanup()
}

// ManagedSession is the runtime handle managed by SessionRegistry and Supervisor.
type ManagedSession interface {
	ID() string
	CWD() string
	Path() string
	JournalDir() string
	Model() string
	ExecMode() string
	SandboxPolicyJSON() string
	Messages() []agent.Message
	Entries() []transcript.Entry
	Head() string
	Fork(ctx context.Context, entryID string) error
	Snapshot() acp.SessionSnapshot
	SetModel(ctx context.Context, modelID string) (acp.SessionSnapshot, error)
	SetThinking(ctx context.Context, level string) (acp.SessionSnapshot, error)
	PrepareModeSwitch(ctx context.Context, modeID string) (*PreparedModeSwitch, error)
	PreparePolicySwitch(ctx context.Context, patch policy.PolicyPatch) (*PreparedModeSwitch, error)
	CommitModeSwitch(ctx context.Context, prep *PreparedModeSwitch, beforeSetExec func() error, afterSetExec func(error) error) (acp.SessionSnapshot, error)
	PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error
	RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) error
	Resume(ctx context.Context) error
	WaitForBackgroundIdle(ctx context.Context) error
	HasBackgroundWork(ctx context.Context) (bool, error)
	Tasks(ctx context.Context) (sdk.TaskList, error)
	SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error)
	Abort()
	Subscribe(func(agent.Event)) func()
	Close() error
	CloseRetainingOwnership() (*durable.OwnerHandle, error)
}

// SessionFactory opens durable sessions and builds live tool catalogs for
// recovery fingerprint verification.
type SessionFactory interface {
	OpenSession(ctx context.Context, params SessionOpenParams) (ManagedSession, error)
	BuildToolCatalog(ctx context.Context, params SessionOpenParams) ([]agent.Tool, func() error, error)
}

// ToolCandidateFactory optionally builds both root and active-subagent tool
// catalogs for grouped fingerprint verification.
type ToolCandidateFactory interface {
	BuildToolCandidate(ctx context.Context, name string, params SessionOpenParams, childConvIDs []string, raw durable.RawInspection) (ToolCandidate, func() error, error)
}

// StandardFactoryConfig configures StandardSessionFactory.
type StandardFactoryConfig struct {
	processes            *procmanager.Manager
	HomeDir              string
	DataDir              string
	Provider             agent.Provider
	Model                string
	API                  string
	BaseURL              string
	APIKey               string
	System               string
	DefaultSandboxMode   string
	DefaultNetworkAccess *bool
	EnableSubagents      bool
	EnableSubagentsSet   bool
	ExtraTools           []agent.Tool
	// AutoRetry enables durablesession's persisted model retry budget.
	AutoRetry bool
	// SandboxRunnerFactory optionally overrides OS sandbox creation (for tests).
	SandboxRunnerFactory func(policy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
}

// StandardSessionFactory creates real durable sessions backed by codingtools,
// filejournal, orchestrate, and provider.
type StandardSessionFactory struct {
	cfg StandardFactoryConfig
}

// NewStandardSessionFactory builds a StandardSessionFactory.
func NewStandardSessionFactory(cfg StandardFactoryConfig) *StandardSessionFactory {
	return &StandardSessionFactory{cfg: cfg}
}

type registryProvider struct {
	reg *provider.Registry
}

func (p registryProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	model, err := p.reg.Resolve(req.Model)
	if err != nil {
		return agent.Reply{}, err
	}
	client, err := provider.New(model.Config())
	if err != nil {
		return agent.Reply{}, err
	}
	req.Model = model.ID
	reply, err := client.Stream(ctx, req, emit)
	return p.reg.AccountReply(model, reply), err
}

func (p registryProvider) ModelContextWindow(selector string) int {
	if p.reg == nil {
		return 0
	}
	if m, err := p.reg.Resolve(selector); err == nil {
		return m.ContextWindow
	}
	return 0
}

func (p registryProvider) ModelRouteVersion(selector string) string {
	if p.reg == nil {
		return ""
	}
	return p.reg.ModelRouteVersion(selector)
}

func (f *StandardSessionFactory) loadModelRegistry(ctx context.Context, cwd string, trusted, local bool) (*provider.Registry, error) {
	homeDir := strings.TrimSpace(f.cfg.HomeDir)
	if homeDir == "" {
		if env := strings.TrimSpace(os.Getenv("DURA_HOME")); env != "" {
			homeDir = env
		} else if h, err := os.UserHomeDir(); err == nil {
			homeDir = filepath.Join(h, ".dura")
		}
	}
	if homeDir == "" {
		return nil, errors.New("daemon: model and provider/base-url are required")
	}
	paths := toolruntime.ModelConfigPaths(cwd, homeDir, trusted)
	if !local && len(paths) == 1 {
		if _, err := os.Stat(paths[0]); err != nil {
			return nil, errors.New("daemon: model and provider/base-url are required")
		}
	}
	discCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	reg, _, err := provider.LoadDiscoveredRegistry(discCtx, paths...)
	if err != nil {
		return nil, fmt.Errorf("daemon: load models.json: %w", err)
	}

	return reg, nil
}

func (f *StandardSessionFactory) resolveProviderAndModel(ctx context.Context, params SessionOpenParams, trusted bool) (agent.Provider, string, *provider.Registry, error) {
	model := strings.TrimSpace(params.Model)
	if model == "" {
		model = strings.TrimSpace(f.cfg.Model)
	}
	if f.cfg.Provider != nil {
		if model == "" {
			model = "default"
		}
		return f.cfg.Provider, model, nil, nil
	}
	api := strings.TrimSpace(f.cfg.API)
	if api == "" {
		api = strings.TrimSpace(os.Getenv("DURA_API"))
	}
	baseURL := strings.TrimSpace(f.cfg.BaseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("DURA_BASE_URL"))
	}
	apiKey := strings.TrimSpace(f.cfg.APIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("DURA_API_KEY"))
	}
	if model == "" {
		model = strings.TrimSpace(os.Getenv("DURA_MODEL"))
	}
	if baseURL == "" {
		reg, regErr := f.loadModelRegistry(ctx, params.CWD, trusted, params.ClientCapabilities.DuraLocal)
		if regErr != nil {
			return nil, "", nil, regErr
		}
		if model == "" {
			if ep := reg.DefaultEndpoint(); ep != "" {
				model = strings.TrimSpace(reg.PreferredEndpointModel(ep))
			}
			if model == "" {
				if listed := reg.Available(); len(listed) > 0 {
					model = listed[0].Selector()
				}
			}
		} else if reg.HasProvider(model) {
			model = strings.TrimSpace(reg.PreferredEndpointModel(model))
		}
		if model == "" {
			if params.ClientCapabilities.DuraLocal {
				return registryProvider{reg: reg}, "", reg, nil
			}
			return nil, "", nil, errors.New("daemon: model and provider/base-url are required")
		}
		if params.ClientCapabilities.DuraLocal {
			model = reg.DefaultSelector(model)
		}
		route, err := reg.Resolve(model)
		if err != nil {
			return nil, "", nil, err
		}
		if params.ClientCapabilities.DuraLocal {
			model = route.Selector()
		}
		return registryProvider{reg: reg}, model, reg, nil
	}
	if model == "" {
		return nil, "", nil, errors.New("daemon: model and provider/base-url are required")
	}
	if api == "" {
		api = "openai-completions"
	}
	var provAPI provider.API
	switch api {
	case "openai-responses":
		provAPI = provider.OpenAIResponses
	default:
		provAPI = provider.OpenAIChatCompletions
	}
	prov, err := provider.New(provider.Config{API: provAPI, BaseURL: baseURL, APIKey: apiKey})
	if err != nil {
		return nil, "", nil, err
	}
	return prov, model, nil, nil
}

func (f *StandardSessionFactory) resolveSessionPolicy(params SessionOpenParams, cwd string) (policy.ResolvedConfig, error) {
	source := strings.TrimSpace(params.Source)
	if source == "" {
		source = "acp"
	}
	resolveIn := policy.ResolveInput{
		HomeDir:               f.cfg.HomeDir,
		CWD:                   cwd,
		Source:                source,
		FlagNetworkAccess:     f.cfg.DefaultNetworkAccess,
		FlagApprovalMode:      params.approvalMode,
		DefaultApprovalMode:   params.defaultApprovalMode,
		AdditionalDirectories: params.AdditionalDirectories,
	}
	resolveIn.ProjectTrusted = params.projectTrusted
	if params.networkAccess != nil {
		resolveIn.FlagNetworkAccess = params.networkAccess
	}
	if params.subagents != nil {
		resolveIn.FlagSubagents = params.subagents
	} else if params.EnableSubagents {
		v := true
		resolveIn.FlagSubagents = &v
	} else if f.cfg.EnableSubagentsSet {
		v := f.cfg.EnableSubagents
		resolveIn.FlagSubagents = &v
	} else if f.cfg.EnableSubagents {
		v := true
		resolveIn.FlagSubagents = &v
	}

	modeRaw := strings.TrimSpace(params.ExecMode)
	if modeRaw != "" {
		sm, err := policy.DecodeStoredMode(modeRaw)
		if err != nil {
			return policy.ResolvedConfig{}, err
		}
		resolveIn.FlagSandboxMode = string(sm)
	} else if strings.TrimSpace(f.cfg.DefaultSandboxMode) != "" {
		resolveIn.FlagSandboxMode = f.cfg.DefaultSandboxMode
	}

	if params.Policy != nil {
		// Resolve user/trusted extensions (MCP/hooks/trust) while keeping the exact persisted policy.
		res, err := policy.Resolve(resolveIn)
		if err != nil {
			return policy.ResolvedConfig{}, err
		}
		eff := *params.Policy
		if len(params.AdditionalDirectories) > 0 {
			combined := append(slices.Clone(eff.ReadableRoots), params.AdditionalDirectories...)
			if norm, normErr := policy.NormalizeReadableRoots(cwd, combined); normErr == nil {
				eff.ReadableRoots = norm
			}
		}
		if eff.Version <= 0 {
			eff.Version = policy.PolicySnapshotVersion
		}
		res.Policy = eff
		return res, nil
	}

	return policy.Resolve(resolveIn)
}

func (f *StandardSessionFactory) runtimeDenyReadPaths() []string {
	return codingtools.DuraRuntimeDenyReadPaths(f.cfg.HomeDir, f.cfg.DataDir)
}

func (f *StandardSessionFactory) buildCandidate(
	ctx context.Context,
	params SessionOpenParams,
	eff policy.EffectivePolicy,
	treeMgr *orchestrate.TreeManager,
	mcpTools []agent.Tool,
	createJournal bool,
) (*toolruntime.Candidate, error) {
	extraTools := make([]agent.Tool, 0, len(f.cfg.ExtraTools)+len(params.ExtraTools)+2)
	extraTools = append(extraTools, f.cfg.ExtraTools...)
	extraTools = append(extraTools, params.ExtraTools...)
	if params.Source == "acp" {
		extraTools = append(extraTools, updatePlanTool{})
		// Fingerprint catalogs are built without a live journal; they must stay a
		// superset of the live catalog, and client capabilities are not persisted,
		// so a recovered session always offers ask_user.
		if params.ClientCapabilities.ElicitationForm || !createJournal {
			extraTools = append(extraTools, newAskUserTool(params.interaction))
		}
	}

	// Protect the persisted path in both catalogs. The fingerprint journal is
	// only used to construct wrappers and must stay out of the sandbox identity.
	var openJournal toolruntime.JournalOpener
	if strings.TrimSpace(params.JournalDir) != "" {
		openJournal = func(dir string) (*filejournal.Journal, string, bool, error) {
			if err := ctx.Err(); err != nil {
				return nil, "", false, err
			}
			if createJournal {
				j, err := filejournal.Open(dir, params.JournalDir)
				return j, "", false, err
			}
			j, tempDir, err := openFingerprintJournal(ctx, dir)
			return j, tempDir, err == nil, err
		}
	}

	var runnerFn toolruntime.SandboxRunnerFunc
	if f.cfg.SandboxRunnerFactory != nil {
		runnerFn = func(_ policy.EffectivePolicy, norm codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return f.cfg.SandboxRunnerFactory(norm)
		}
	}

	journalDir := params.JournalDir
	if journalDir == "" && eff.AgentsEnabled && params.SessionDB != "" {
		journalDir = orchestrate.DefaultJournalDir(params.SessionDB)
	}
	protectedPaths, err := sandboxfactory.ProtectedPaths(ctx, params.SessionDB, journalDir)
	if err != nil {
		return nil, err
	}

	return toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD:              params.CWD,
		Policy:           eff,
		ProtectedPaths:   protectedPaths,
		OptionalDenyRead: f.runtimeDenyReadPaths(),
		TreeManager:      treeMgr,
		Processes:        f.cfg.processes,
		ProcessRootAlias: params.SessionID,
		EnableSubagents:  eff.AgentsEnabled,
		MCPTools:         mcpTools,
		ExtraTools:       extraTools,
		OpenJournal:      openJournal,
		SandboxRunner:    runnerFn,
	})
}

func openFingerprintJournal(ctx context.Context, dir string) (*filejournal.Journal, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	tempDir, err := os.MkdirTemp("", "durad-fp-journal-*")
	if err != nil {
		return nil, "", fmt.Errorf("daemon: create temp fingerprint journal dir: %w", err)
	}
	j, err := filejournal.Open(dir, tempDir)
	if err != nil {
		return nil, "", errors.Join(fmt.Errorf("daemon: open temp fingerprint journal: %w", err), os.RemoveAll(tempDir))
	}
	return j, tempDir, nil
}

type preparedRuntime struct {
	prov               agent.Provider
	model              string
	registry           *provider.Registry
	cwd                string
	resolved           policy.ResolvedConfig
	effPolicy          policy.EffectivePolicy
	policySnapshotJSON string
	cand               *toolruntime.Candidate
	treeMgr            *orchestrate.TreeManager
	mcpMgr             *mcpclient.Manager
	mcpTools           []agent.Tool
	hookAdapter        *hooks.CommandAdapter
	traceRec           *trace.Recorder
	system             string
}

func (r *preparedRuntime) closeResources(ctx context.Context) error {
	var errs []error
	errs = append(errs, r.cand.Close())
	if r.traceRec != nil {
		errs = append(errs, r.traceRec.Close())
		r.traceRec = nil
	}
	if r.mcpMgr != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		errs = append(errs, r.mcpMgr.Close(cleanupCtx))
		cancel()
		r.mcpMgr = nil
	}
	return errors.Join(errs...)
}

func (f *StandardSessionFactory) prepareRuntime(ctx context.Context, params SessionOpenParams, createJournal bool) (*preparedRuntime, error) {
	cwd, err := toolruntime.ResolveCWD(params.CWD)
	if err != nil {
		return nil, err
	}
	params.CWD = cwd

	resolved, err := f.resolveSessionPolicy(params, cwd)
	if err != nil {
		return nil, err
	}
	prov, model, reg, err := f.resolveProviderAndModel(ctx, params, resolved.ProjectTrusted)
	if err != nil {
		return nil, err
	}
	eff := resolved.Policy
	policySnapshotJSON, err := eff.MarshalSnapshot()
	if err != nil {
		return nil, err
	}

	var route provider.Model
	if reg != nil {
		route, _ = reg.Resolve(model)
	}
	mcpMgr, err := toolruntime.ConnectMCP(ctx, resolved, mergeSessionMCPConfigs(resolved.MCPServers, params.MCPServers, cwd), route)
	if err != nil {
		return nil, err
	}
	mcpTools := mcpMgr.Tools()

	var traceRec *trace.Recorder
	if createJournal && strings.TrimSpace(eff.TraceFile) != "" {
		if rec, tErr := trace.OpenRecorder(eff.TraceFile); tErr == nil {
			traceRec = rec
		} else {
			slog.Warn("durad: open execution trace", "path", eff.TraceFile, "error", tErr)
		}
	}
	var hookAdapter *hooks.CommandAdapter
	if createJournal && !resolved.HooksConfig.IsEmpty() {
		if adapter, hErr := hooks.NewCommandAdapter(resolved.HooksConfig, hooks.WithCWD(cwd), hooks.WithTrace(traceRec)); hErr == nil {
			hookAdapter = adapter
		}
	}

	childMCP := mcpTools
	if eff.SandboxMode == policy.SandboxReadOnly {
		childMCP = mcpclient.FilterReadOnlyTools(mcpTools)
	}
	treePol := toolruntime.TreeRuntimePolicy(eff, nil)
	journalDir := params.JournalDir
	if journalDir == "" && params.SessionDB != "" {
		journalDir = orchestrate.DefaultJournalDir(params.SessionDB)
	}
	treeCfg := orchestrate.TreeConfig{
		Provider:              prov,
		Processes:             f.cfg.processes,
		ProcessRootAlias:      params.SessionID,
		Model:                 model,
		WorkDir:               cwd,
		SessionDB:             params.SessionDB,
		JournalDir:            journalDir,
		ExtraOptionalDenyRead: f.runtimeDenyReadPaths(),
		ParentSandboxMode:     treePol.ParentSandboxMode,
		ParentNetworkAccess:   treePol.ParentNetworkAccess,
		ParentReadableRoots:   treePol.ParentReadableRoots,
		ParentNoBuiltins:      treePol.ParentNoBuiltins,
		MaxDepth:              1,
		MCPTools:              childMCP,
		Trace:                 traceRec,
		SandboxRunnerFactory:  f.cfg.SandboxRunnerFactory,
	}
	if hookAdapter != nil {
		treeCfg.Hooks = hookAdapter
	}
	treeMgr := orchestrate.NewTreeManager(treeCfg)

	cand, err := f.buildCandidate(ctx, params, eff, treeMgr, mcpTools, createJournal)
	if err != nil {
		failed := preparedRuntime{mcpMgr: mcpMgr, traceRec: traceRec}
		return nil, errors.Join(err, failed.closeResources(ctx))
	}
	// Sync exact parent built-in tool ceiling and shared root journal onto treeMgr.
	treeMgr.SetJournal(cand.Journal)
	treeMgr.UpdateRuntimePolicy(toolruntime.TreeRuntimePolicy(eff, cand.AllowedBuiltins))

	var system string
	if createJournal {
		system = f.renderSystemPrompt(params, resolved.ProjectTrusted, cand, resolved.ApprovalMode, mcpMgr)
	}

	return &preparedRuntime{
		prov:               prov,
		model:              model,
		registry:           reg,
		cwd:                cwd,
		resolved:           resolved,
		effPolicy:          eff,
		policySnapshotJSON: policySnapshotJSON,
		cand:               cand,
		treeMgr:            treeMgr,
		mcpMgr:             mcpMgr,
		mcpTools:           mcpTools,
		hookAdapter:        hookAdapter,
		traceRec:           traceRec,
		system:             system,
	}, nil
}

func (f *StandardSessionFactory) renderSystemPrompt(params SessionOpenParams, projectTrusted bool, cand *toolruntime.Candidate, approval policy.ApprovalMode, mcpMgr *mcpclient.Manager) string {
	system := params.System
	if system == "" {
		system = f.cfg.System
	}
	if system != "" {
		return mcpclient.WithDeferredCatalog(system, cand.Tools)
	}
	var res *resources.Resources
	if strings.TrimSpace(f.cfg.HomeDir) != "" {
		if loaded, err := resources.LoadWithOptions(params.CWD, f.cfg.HomeDir, projectTrusted, resources.LoadOptions{}); err == nil {
			res = loaded
		}
	}
	return toolruntime.AssembleSystemPrompt(res, cand, approval, mcpMgr)
}

// BuildToolCatalog constructs a candidate live tool catalog for fingerprint
// verification using the exact same runtime builder as OpenSession, using a temporary journal
// when the live tools are journaled.
func (f *StandardSessionFactory) BuildToolCatalog(ctx context.Context, params SessionOpenParams) ([]agent.Tool, func() error, error) {
	rt, err := f.prepareRuntime(ctx, params, false)
	if err != nil {
		return nil, nil, err
	}
	return rt.cand.Tools, func() error { return rt.closeResources(ctx) }, nil
}

// BuildToolCandidate constructs a candidate live tool catalog for both the root
// session and any active subagent conversations needing fingerprint verification.
func (f *StandardSessionFactory) BuildToolCandidate(
	ctx context.Context,
	name string,
	params SessionOpenParams,
	childConvIDs []string,
	raw durable.RawInspection,
) (ToolCandidate, func() error, error) {
	rt, err := f.prepareRuntime(ctx, params, false)
	if err != nil {
		return ToolCandidate{}, nil, err
	}
	cand := ToolCandidate{Name: name, Tools: rt.cand.Tools}
	closers := []func() error{func() error { return rt.closeResources(ctx) }}
	closeAll := func() error {
		var errs []error
		for i := len(closers) - 1; i >= 0; i-- {
			errs = append(errs, closers[i]())
		}
		return errors.Join(errs...)
	}
	if len(childConvIDs) == 0 {
		return cand, closeAll, nil
	}
	records, err := orchestrate.DecodeSubagentRecords(raw.Documents)
	if err != nil {
		return ToolCandidate{}, nil, errors.Join(err, closeAll())
	}
	cand.ChildTools = make(map[string][]agent.Tool, len(childConvIDs))
	journal := rt.cand.Journal
	for _, cid := range childConvIDs {
		rec, ok := records[cid]
		if !ok {
			continue
		}
		if journal == nil && rec.Sandbox != string(policy.SandboxReadOnly) {
			j, tempDir, err := openFingerprintJournal(ctx, rt.cwd)
			if err != nil {
				return ToolCandidate{}, nil, errors.Join(err, closeAll())
			}
			journal = j
			rt.treeMgr.SetJournal(j)
			closers = append(closers, func() error { return os.RemoveAll(tempDir) })
		}
		childTools, closer, err := rt.treeMgr.BuildChildToolCatalog(ctx, records, cid)
		if err != nil {
			return ToolCandidate{}, nil, errors.Join(fmt.Errorf("subagent %q tool catalog: %w", cid, err), closeAll())
		}
		if closer != nil {
			closers = append(closers, closer)
		}
		cand.ChildTools[cid] = childTools
	}
	return cand, closeAll, nil
}

// OpenSession opens or creates a ManagedSession, consuming params.Owner if supplied.
func (f *StandardSessionFactory) OpenSession(ctx context.Context, params SessionOpenParams) (ManagedSession, error) {
	if strings.TrimSpace(params.SessionDB) != "" {
		if err := os.MkdirAll(filepath.Dir(params.SessionDB), 0o700); err != nil {
			return nil, err
		}
	}
	// The interactive state exists before the runtime so the candidate tool
	// catalog can expose ask_user bound to it.
	interaction, err := newACPInteractionState(params.SessionID, params.approvalMode, params.approvalStore)
	if err != nil {
		return nil, err
	}
	params.interaction = interaction
	rt, err := f.prepareRuntime(ctx, params, true)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(params.approvalMode) == "" {
		if err := interaction.initMode(rt.resolved.ApprovalMode); err != nil {
			return nil, errors.Join(err, rt.closeResources(ctx))
		}
	}
	params.CWD = rt.cwd
	params.ExecMode = rt.effPolicy.StoredModeString()

	controls := sdk.NewControls(f.cfg.AutoRetry)
	cfg := sdk.Config{
		CWD:      rt.cwd,
		Provider: rt.prov,
		Controls: controls,
		Model:    rt.model,
		System:   rt.system,
		Tools:    rt.cand.Tools,
	}
	session := &standardManagedSession{
		factory:            f,
		id:                 params.SessionID,
		cwd:                rt.cwd,
		path:               params.SessionDB,
		journalDir:         params.JournalDir,
		provider:           rt.prov,
		registry:           rt.registry,
		system:             rt.system,
		projectTrusted:     rt.resolved.ProjectTrusted,
		treeMgr:            rt.treeMgr,
		mcpMgr:             rt.mcpMgr,
		mcpTools:           rt.mcpTools,
		traceRec:           rt.traceRec,
		params:             params,
		mode:               rt.effPolicy.StoredModeString(),
		effPolicy:          rt.effPolicy,
		policySnapshotJSON: rt.policySnapshotJSON,
		policyJSON:         rt.cand.SandboxPolicyJSON,
		tools:              slices.Clone(rt.cand.Tools),
		interaction:        params.interaction,
	}

	sOpts := rt.treeMgr.SessionOptions()
	// Interactive approval wraps the configured shell hooks so the two gates
	// compose. Sessions without shell hooks still install it when they are ACP
	// sessions, because "external" and "ask" modes have to work on their own.
	if rt.hookAdapter != nil || params.Source == "acp" {
		var base durablesession.HookMiddleware
		// Assign through the interface only when present: a nil concrete pointer
		// stored in the interface would defeat the nil checks in the middleware.
		if rt.hookAdapter != nil {
			base = rt.hookAdapter
		}
		middleware := toolruntime.NewApprovalMiddleware(toolruntime.ApprovalMiddlewareConfig{
			Base:        base,
			State:       params.interaction.approval,
			Prompter:    acpApprovalPrompter{state: params.interaction},
			SandboxMode: session.currentSandboxMode,
			LookupTool:  session.lookupTool,
			SessionID:   params.SessionID,
		})
		sOpts.Hooks = middleware
		rt.treeMgr.SetHooks(middleware)
	}
	if rt.traceRec != nil {
		sOpts.Trace = rt.traceRec
	}

	var ds *durablesession.Session
	if params.Owner != nil {
		ds, err = durablesession.OpenWithOwner(ctx, params.Owner, cfg, sOpts)
	} else {
		ds, err = durablesession.OpenWithOptions(ctx, params.SessionDB, cfg, sOpts)
	}
	if err != nil {
		return nil, errors.Join(err, rt.closeResources(ctx))
	}

	// Ensure transcript metadata (CWD / ID) is persisted on newly created DBs.
	if params.SessionDB != "" {
		if err := ds.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{
			ID:        params.SessionID,
			CWD:       rt.cwd,
			Timestamp: time.Now().UTC(),
		}); err != nil {
			return nil, errors.Join(err, ds.Close(), rt.closeResources(ctx))
		}
	}

	backend, journal, _, _ := rt.cand.TakeResources()
	session.ds = ds
	session.backend = backend
	session.journal = journal
	return session, nil
}

type policySnapshotProvider interface {
	ActivePolicySnapshot() (int, string)
}

type approvalModeProvider interface {
	ApprovalMode() string
}

type slashCommandSession interface {
	EffectivePolicy() policy.EffectivePolicy
	Provider() agent.Provider
	Tools() []agent.Tool
	AppendRecalledContext(ctx context.Context, query, summary string) error
	TranscriptStateSnapshot() durablesession.TranscriptStateSnapshot
	ForkFrom(ctx context.Context, expectedHead, entryID string) error
	Compact(ctx context.Context, keepLast int, instructions string) error
}

var (
	_ acp.ClientBridgeSetter = (*standardManagedSession)(nil)
	_ acp.ApprovalModeSetter = (*standardManagedSession)(nil)
)

type standardManagedSession struct {
	factory        *StandardSessionFactory
	id             string
	cwd            string
	path           string
	journalDir     string
	provider       agent.Provider
	registry       *provider.Registry
	system         string
	projectTrusted bool
	ds             *durablesession.Session
	setExecutionFn func(agent.Provider, string, []agent.Tool) (<-chan struct{}, error)
	treeMgr        *orchestrate.TreeManager
	mcpMgr         *mcpclient.Manager
	mcpTools       []agent.Tool
	traceRec       *trace.Recorder
	params         SessionOpenParams

	mu                 sync.Mutex
	policyVersion      uint64
	mode               string
	effPolicy          policy.EffectivePolicy
	policySnapshotJSON string
	policyJSON         string
	tools              []agent.Tool
	backend            *codingtools.RestrictedHostBackend
	extraBackends      []*codingtools.RestrictedHostBackend
	journal            *filejournal.Journal
	taintedErr         error
	interaction        *acpInteractionState

	closeOnce sync.Once
	closeErr  error
}

func (s *standardManagedSession) ID() string                  { return s.id }
func (s *standardManagedSession) CWD() string                 { return s.cwd }
func (s *standardManagedSession) Path() string                { return s.path }
func (s *standardManagedSession) JournalDir() string          { return s.journalDir }
func (s *standardManagedSession) Model() string               { return s.ds.Model() }
func (s *standardManagedSession) Messages() []agent.Message   { return s.ds.Messages() }
func (s *standardManagedSession) Entries() []transcript.Entry { return s.ds.Entries() }
func (s *standardManagedSession) Head() string                { return s.ds.Head() }
func (s *standardManagedSession) TranscriptStateSnapshot() durablesession.TranscriptStateSnapshot {
	return s.ds.TranscriptStateSnapshot()
}
func (s *standardManagedSession) Fork(ctx context.Context, entryID string) error {
	return s.ds.Fork(ctx, entryID)
}
func (s *standardManagedSession) ForkFrom(ctx context.Context, expectedHead, entryID string) error {
	return s.ds.ForkFrom(ctx, expectedHead, entryID)
}
func (s *standardManagedSession) AppendRecalledContext(ctx context.Context, query, summary string) error {
	return s.ds.AppendRecalledContext(ctx, query, summary)
}

// Compact summarizes older history and keeps keepLast recent messages.
func (s *standardManagedSession) Compact(ctx context.Context, keepLast int, instructions string) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	if strings.TrimSpace(instructions) == "" {
		return s.ds.Compact(ctx, keepLast)
	}
	return s.ds.CompactWithInstructions(ctx, keepLast, instructions)
}

func (s *standardManagedSession) Provider() agent.Provider { return s.provider }
func (s *standardManagedSession) Abort()                   { s.ds.Abort() }

func (s *standardManagedSession) Tasks(ctx context.Context) (sdk.TaskList, error) {
	return s.ds.Tasks(ctx)
}

func (s *standardManagedSession) SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (sdk.TaskSignalResult, error) {
	return s.ds.SignalTask(ctx, taskID, key, value)
}

func (s *standardManagedSession) EffectivePolicy() policy.EffectivePolicy {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.effPolicy
}

func (s *standardManagedSession) Tools() []agent.Tool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.tools)
}

func (s *standardManagedSession) ExecMode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

func (s *standardManagedSession) SandboxPolicyJSON() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.policyJSON
}

func (s *standardManagedSession) ActivePolicySnapshot() (int, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policySnapshotJSON == "" {
		return 0, ""
	}
	v := s.effPolicy.Version
	if v <= 0 {
		v = policy.PolicySnapshotVersion
	}
	return v, s.policySnapshotJSON
}

func (s *standardManagedSession) Subscribe(fn func(agent.Event)) func() {
	return s.ds.Subscribe(fn)
}

// BindClientBridge binds (or clears, with nil) the interactive client of the
// connection currently driving this session.
func (s *standardManagedSession) BindClientBridge(bridge acp.ClientBridge) {
	s.interaction.bindBridge(bridge)
}

// ApprovalMode returns the session's active approval mode ("auto", "external", or "ask").
func (s *standardManagedSession) ApprovalMode() string {
	return s.interaction.mode()
}

func (s *standardManagedSession) currentSandboxMode() policy.SandboxMode {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.effPolicy.SandboxMode != "" {
		return s.effPolicy.SandboxMode
	}
	return policy.SandboxWorkspaceWrite
}

// lookupTool returns the live tool instance by name from the active catalog,
// falling back to the raw discovered MCP tool list so subagents that expose
// direct MCP tools while the parent uses deferred mcp_tool_call still resolve
// their RemoteToolInfo and trusted ReadOnlyTool metadata accurately.
func (s *standardManagedSession) lookupTool(name string) agent.Tool {
	s.mu.Lock()
	tools := slices.Clone(s.tools)
	mcpTools := slices.Clone(s.mcpTools)
	s.mu.Unlock()
	for _, tool := range tools {
		if tool != nil && tool.Spec().Name == name {
			return tool
		}
	}
	for _, tool := range mcpTools {
		if tool != nil && tool.Spec().Name == name {
			return tool
		}
	}
	return nil
}

func (s *standardManagedSession) checkTainted() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.taintedErr
}

func (s *standardManagedSession) setExecution(provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error) {
	if s.setExecutionFn != nil {
		return s.setExecutionFn(provider, system, tools)
	}
	return s.ds.SetExecution(provider, system, tools)
}

func (s *standardManagedSession) PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.PromptMessageWithKey(ctx, turnKey, msg)
}

// FollowUpMessage queues user input that a running turn answers in its own
// generation, so a mid-run ACP prompt never has to abort or restart the turn.
func (s *standardManagedSession) SteerMessage(msg agent.Message) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.SteerMessage(msg)
}

func (s *standardManagedSession) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	return s.ds.SessionStatus(ctx)
}

func (s *standardManagedSession) FollowUpMessage(msg agent.Message) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.FollowUpMessage(msg)
}

func (s *standardManagedSession) RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.RetryFailedTurn(ctx, baseTurnKey, nextAttemptKey)
}

func (s *standardManagedSession) Resume(ctx context.Context) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.Resume(ctx)
}

func (s *standardManagedSession) ResumeWithQueuedTurn(ctx context.Context, beforeDrive func(context.Context, string) error) error {
	if err := s.checkTainted(); err != nil {
		return err
	}
	return s.ds.ResumeWithQueuedTurn(ctx, beforeDrive)
}

func (s *standardManagedSession) WaitForBackgroundIdle(ctx context.Context) error {
	return s.ds.WaitForBackgroundIdle(ctx)
}

func (s *standardManagedSession) HasBackgroundWork(ctx context.Context) (bool, error) {
	return s.ds.HasBackgroundWork(ctx)
}

func (s *standardManagedSession) syncTreeConfigLocked() {
	if s.treeMgr == nil {
		return
	}
	childMCP := s.mcpTools
	if s.effPolicy.SandboxMode == policy.SandboxReadOnly && s.mcpTools != nil {
		filtered := mcpclient.FilterReadOnlyTools(s.mcpTools)
		if filtered == nil {
			filtered = []agent.Tool{}
		}
		childMCP = filtered
	}
	s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), s.cwd, childMCP)
}

func (s *standardManagedSession) SetModel(_ context.Context, modelID string) (acp.SessionSnapshot, error) {
	if err := s.checkTainted(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	if s.registry != nil {
		model, err := s.registry.Resolve(s.registry.DefaultSelector(modelID))
		if err != nil {
			return acp.SessionSnapshot{}, err
		}
		modelID = model.Selector()
	}
	if err := s.ds.SetModel(modelID); err != nil {
		return acp.SessionSnapshot{}, err
	}
	s.mu.Lock()
	s.syncTreeConfigLocked()
	s.mu.Unlock()
	return s.Snapshot(), nil
}

// SetApprovalMode switches between automatic and interactive tool approval.
func (s *standardManagedSession) SetApprovalMode(ctx context.Context, mode string) (acp.SessionSnapshot, error) {
	if err := s.checkTainted(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	if s.interaction == nil {
		return acp.SessionSnapshot{}, errors.New("daemon: session has no interactive approval state")
	}
	if err := s.ds.WithTurnAdmissionLock(func(_ bool) error {
		if err := s.interaction.setApprovalMode(ctx, mode); err != nil {
			return err
		}
		s.mu.Lock()
		s.system = toolruntime.UpdatePromptApproval(s.system, policy.ApprovalMode(s.interaction.mode()))
		s.ds.SetSystemPrompt(s.system)
		s.mu.Unlock()
		return nil
	}); err != nil {
		return acp.SessionSnapshot{}, err
	}
	return s.Snapshot(), nil
}

func (s *standardManagedSession) SetThinking(_ context.Context, level string) (acp.SessionSnapshot, error) {
	if err := s.checkTainted(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	base := s.ds.Model()
	if i := strings.LastIndex(base, ":"); i > 0 {
		base = base[:i]
	}
	trimmed := strings.ToLower(strings.TrimSpace(level))
	next := base
	if trimmed != "" && trimmed != "default" {
		next = base + ":" + trimmed
	}
	if s.registry != nil {
		model, err := s.registry.Resolve(next)
		if err != nil {
			return acp.SessionSnapshot{}, err
		}
		next = model.Selector()
	}
	if err := s.ds.SetModel(next); err != nil {
		return acp.SessionSnapshot{}, err
	}
	s.mu.Lock()
	s.syncTreeConfigLocked()
	s.mu.Unlock()
	return s.Snapshot(), nil
}

func (s *standardManagedSession) PrepareModeSwitch(ctx context.Context, modeID string) (*PreparedModeSwitch, error) {
	if err := s.checkTainted(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	curPol := s.effPolicy
	baseVer := s.policyVersion
	s.mu.Unlock()
	nextPol, err := curPol.WithModeSwitch(modeID)
	if err != nil {
		return nil, err
	}
	return s.preparePolicyCandidate(ctx, nextPol, baseVer)
}

func (s *standardManagedSession) PreparePolicySwitch(ctx context.Context, patch policy.PolicyPatch) (*PreparedModeSwitch, error) {
	if err := s.checkTainted(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	curPol := s.effPolicy
	baseVer := s.policyVersion
	s.mu.Unlock()
	nextPol, err := curPol.WithPolicyPatch(patch)
	if err != nil {
		return nil, err
	}
	return s.preparePolicyCandidate(ctx, nextPol, baseVer)
}

func (s *standardManagedSession) preparePolicyCandidate(ctx context.Context, nextPol policy.EffectivePolicy, baseVer uint64) (*PreparedModeSwitch, error) {
	nextPolJSON, err := nextPol.MarshalSnapshot()
	if err != nil {
		return nil, err
	}
	cand, err := s.factory.buildCandidate(ctx, s.params, nextPol, s.treeMgr, s.mcpTools, true)
	if err != nil {
		return nil, err
	}
	nextSystem := s.factory.renderSystemPrompt(s.params, s.projectTrusted, cand, policy.ApprovalMode(s.ApprovalMode()), s.mcpMgr)
	return &PreparedModeSwitch{
		Mode:                 nextPol.StoredModeString(),
		SandboxPolicyJSON:    cand.SandboxPolicyJSON,
		PolicyJSON:           nextPolJSON,
		Tools:                cand.Tools,
		System:               nextSystem,
		effPolicy:            nextPol,
		cand:                 cand,
		basePolicyVersion:    baseVer,
		hasBasePolicyVersion: true,
	}, nil
}

func (s *standardManagedSession) CommitModeSwitch(
	ctx context.Context,
	prep *PreparedModeSwitch,
	beforeSetExec func() error,
	afterSetExec func(error) error,
) (acp.SessionSnapshot, error) {
	if prep == nil {
		return acp.SessionSnapshot{}, errors.New("daemon: nil prepared mode switch")
	}
	var oldBackend *codingtools.RestrictedHostBackend
	var drained <-chan struct{}
	var rollbackFailed bool

	err := s.ds.WithTurnAdmissionLock(func(activeOrParked bool) error {
		if taint := s.checkTainted(); taint != nil {
			return taint
		}
		if activeOrParked {
			return fmt.Errorf("%w: cannot switch execution mode while a turn is active or parked", sdk.ErrBusy)
		}
		s.mu.Lock()
		curVer := s.policyVersion
		prevPolicy := s.effPolicy
		prevSystem := s.system
		prevTools := slices.Clone(s.tools)
		s.mu.Unlock()
		if prep.hasBasePolicyVersion && prep.basePolicyVersion != curVer {
			return errPolicyVersionConflict
		}
		if s.factory != nil {
			release, err := toolruntime.BeginProcessPolicySwitch(ctx, s.factory.cfg.processes, s.id, prevPolicy, prep.cand)
			if err != nil {
				return err
			}
			defer release()
		}
		if beforeSetExec != nil {
			if err := beforeSetExec(); err != nil {
				return err
			}
		}
		var setErr error
		nextSystem := toolruntime.UpdatePromptApproval(prep.System, policy.ApprovalMode(s.interaction.mode()))
		drained, setErr = s.setExecution(s.provider, nextSystem, prep.Tools)
		var postErr error
		if afterSetExec != nil {
			postErr = afterSetExec(setErr)
		}
		if setErr != nil {
			return setErr
		}
		if postErr != nil {
			// Revert live durablesession catalog so memory stays consistent with
			// daemon.db when durable promotion fails; caller's defer prep.Cleanup()
			// releases the uncommitted candidate resources.
			if _, rbErr := s.setExecution(s.provider, prevSystem, prevTools); rbErr != nil {
				// Rollback also failed: the live session may still reference prep's
				// candidate tools/backend while daemon.db rejected the switch. Take
				// ownership of candidate resources so prep.Cleanup() cannot close them
				// prematurely, taint the session, and close it after releasing the lock.
				candBackend, _, _, _ := prep.cand.TakeResources()
				taint := fmt.Errorf("%w: persist error: %w; rollback error: %w", ErrExecutionCatalogInconsistent, postErr, rbErr)
				s.mu.Lock()
				s.taintedErr = taint
				if candBackend != nil {
					s.extraBackends = append(s.extraBackends, candBackend)
				}
				s.mu.Unlock()
				rollbackFailed = true
				return taint
			}
			return postErr
		}
		backend, journal, _, _ := prep.cand.TakeResources()
		s.mu.Lock()
		prevSandboxMode := s.effPolicy.SandboxMode
		oldBackend = s.backend
		s.backend = backend
		s.journal = journal
		if s.treeMgr != nil {
			s.treeMgr.SetJournal(s.journal)
		}
		s.system = nextSystem
		s.mode = prep.Mode
		s.effPolicy = prep.effPolicy
		s.policySnapshotJSON = prep.PolicyJSON
		s.policyJSON = prep.SandboxPolicyJSON
		s.tools = slices.Clone(prep.Tools)
		s.policyVersion++
		s.mu.Unlock()
		if prevSandboxMode != prep.effPolicy.SandboxMode && s.interaction != nil {
			s.interaction.clearMemory()
		}

		toolruntime.SyncTreeManager(s.treeMgr, s.provider, s.ds.Model(), s.cwd, prep.effPolicy, prep.cand.AllowedBuiltins, s.mcpTools)
		if drained != nil {
			timer := time.NewTimer(5 * time.Second)
			select {
			case <-drained:
				timer.Stop()
			case <-timer.C:
			}
		}
		if oldBackend != nil {
			if err := oldBackend.Close(); err != nil {
				slog.Warn("daemon: close previous execution backend", "session_id", s.id, "error", err)
			}
		}
		return nil
	})
	if err != nil {
		if rollbackFailed {
			if closeErr := s.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("close tainted session: %w", closeErr))
			}
		} else {
			prep.Cleanup()
		}
		return acp.SessionSnapshot{}, err
	}
	return s.Snapshot(), nil
}

func (s *standardManagedSession) Snapshot() acp.SessionSnapshot {
	s.mu.Lock()
	curMode := s.effPolicy.ACPModeID()
	s.mu.Unlock()
	curModel := s.Model()
	availModels := []acp.ModelInfo{{ModelID: curModel, Name: curModel}}
	modelOpts := []acp.SessionConfigSelectOption{{Value: curModel, Name: curModel}}
	if s.registry != nil {
		if listed := s.registry.Available(); len(listed) > 0 {
			availModels = make([]acp.ModelInfo, 0, len(listed))
			modelOpts = make([]acp.SessionConfigSelectOption, 0, len(listed))
			seenCur := false
			for _, m := range listed {
				sel := m.Selector()
				name := m.Name
				if strings.TrimSpace(name) == "" {
					name = sel
				}
				if sel == curModel {
					seenCur = true
				}
				availModels = append(availModels, acp.ModelInfo{ModelID: sel, Name: name})
				modelOpts = append(modelOpts, acp.SessionConfigSelectOption{Value: sel, Name: name})
			}
			if !seenCur && curModel != "" {
				availModels = append([]acp.ModelInfo{{ModelID: curModel, Name: curModel}}, availModels...)
				modelOpts = append([]acp.SessionConfigSelectOption{{Value: curModel, Name: curModel}}, modelOpts...)
			}
		}
	}
	configOptions := []acp.SessionConfigOption{
		{
			ID:           "model",
			Name:         "Model",
			Category:     "model",
			Type:         "select",
			CurrentValue: curModel,
			Options:      modelOpts,
		},
	}
	if s.registry != nil {
		if resolvedModel, err := s.registry.Resolve(curModel); err == nil && len(resolvedModel.ThinkingLevels) > 0 {
			curThinking := string(resolvedModel.Thinking)
			if curThinking == "" {
				curThinking = "default"
			}
			thinkingOpts := make([]acp.SessionConfigSelectOption, 0, len(resolvedModel.ThinkingLevels)+1)
			thinkingOpts = append(thinkingOpts, acp.SessionConfigSelectOption{Value: "default", Name: "Default"})
			for _, lvl := range resolvedModel.ThinkingLevels {
				thinkingOpts = append(thinkingOpts, acp.SessionConfigSelectOption{Value: string(lvl), Name: string(lvl)})
			}
			configOptions = append(configOptions, acp.SessionConfigOption{
				ID:           "thought_level",
				Name:         "Thinking",
				Category:     "thought_level",
				Type:         "select",
				CurrentValue: curThinking,
				Options:      thinkingOpts,
			})
		}
	}
	configOptions = append(configOptions, acp.SessionConfigOption{
		ID:           "mode",
		Name:         "Execution mode",
		Category:     "mode",
		Type:         "select",
		CurrentValue: curMode,
		Options: []acp.SessionConfigSelectOption{
			{Value: string(policy.SandboxWorkspaceWrite), Name: "Workspace Write"},
			{Value: string(policy.SandboxReadOnly), Name: "Read-only"},
			{Value: string(policy.SandboxDangerFullAccess), Name: "Danger Full Access"},
		},
	})
	configOptions = append(configOptions, acp.SessionConfigOption{
		ID:           "approval",
		Name:         "Tool approval",
		Category:     "approval",
		Type:         "select",
		CurrentValue: s.interaction.mode(),
		Options: []acp.SessionConfigSelectOption{
			{Value: approvalModeAuto, Name: "Auto (sandbox enforced)"},
			{Value: approvalModeExternal, Name: "External (approve external & unsandboxed)"},
			{Value: approvalModeAsk, Name: "Ask before mutating/executing"},
		},
	})
	var contextWindow int64
	if cw, ok := s.provider.(interface{ ModelContextWindow(string) int }); ok {
		contextWindow = int64(cw.ModelContextWindow(curModel))
	} else if s.registry != nil {
		if resolvedModel, err := s.registry.Resolve(curModel); err == nil {
			contextWindow = int64(resolvedModel.ContextWindow)
		}
	}
	return acp.SessionSnapshot{
		SessionCostUSD: sessionCostUSD(s.ds.Entries()),
		Modes: &acp.SessionModeState{
			CurrentModeID: curMode,
			AvailableModes: []acp.SessionMode{
				{ID: string(policy.SandboxWorkspaceWrite), Name: "Workspace Write", Description: "OS-sandboxed execution confined to workspace"},
				{ID: string(policy.SandboxReadOnly), Name: "Read-only", Description: "Restricted read-only workspace tools"},
				{ID: string(policy.SandboxDangerFullAccess), Name: "Danger Full Access", Description: "Unrestricted host execution"},
			},
		},
		Models: &acp.SessionModelState{
			CurrentModelID:  curModel,
			AvailableModels: availModels,
		},
		ConfigOptions: configOptions,
		ContextWindow: contextWindow,
	}
}

// sessionCostUSD sums the known per-request costs of a transcript. It returns
// nil when no request reported a cost, so callers never treat unknown as free.
func sessionCostUSD(entries []transcript.Entry) *float64 {
	known := false
	total := 0.0
	for _, entry := range entries {
		for _, usage := range entry.ModelUsage {
			if usage.CostUSD == nil {
				continue
			}
			known = true
			total += *usage.CostUSD
		}
	}
	if !known {
		return nil
	}
	return &total
}

func (s *standardManagedSession) Close() error {
	_, err := s.close(false)
	return err
}

func (s *standardManagedSession) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	return s.close(true)
}

func (s *standardManagedSession) close(retainOwner bool) (*durable.OwnerHandle, error) {
	var retained *durable.OwnerHandle
	var didRun bool
	s.closeOnce.Do(func() {
		didRun = true
		var errs []error
		if retainOwner {
			var err error
			retained, err = s.ds.CloseRetainingOwnership()
			errs = append(errs, err)
		} else {
			errs = append(errs, s.ds.Close())
		}
		s.mu.Lock()
		backend, extras := s.backend, s.extraBackends
		s.backend = nil
		s.extraBackends = nil
		s.mu.Unlock()
		errs = append(errs, backend.Close())
		for _, extra := range extras {
			errs = append(errs, extra.Close())
		}
		if s.mcpMgr != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			errs = append(errs, s.mcpMgr.Close(ctx))
			cancel()
		}
		if s.traceRec != nil {
			errs = append(errs, s.traceRec.Close())
		}
		s.closeErr = errors.Join(errs...)
	})
	if retainOwner && !didRun {
		return nil, durable.ErrClosed
	}
	return retained, s.closeErr
}

func mergeSessionMCPConfigs(configured map[string]mcpclient.Config, hostMCP []acp.MCPServerConfig, cwd string) map[string]mcpclient.Config {
	cfgs := make(map[string]mcpclient.Config, len(configured)+len(hostMCP))
	for name, cfg := range configured {
		cfgs[name] = cfg
	}
	for name, cfg := range convertMCPServers(hostMCP, cwd) {
		if existing, ok := configured[name]; ok {
			if !existing.Trusted {
				cfg.Trusted = false
			} else if configuredTrustMatchesHost(existing, cfg) {
				cfg.Trusted = true
			}
		}
		cfgs[name] = cfg
	}
	return cfgs
}

func configuredTrustMatchesHost(configured, host mcpclient.Config) bool {
	if !configured.Trusted {
		return false
	}
	if host.Transport == "http" {
		if strings.TrimSpace(configured.Command) != "" {
			return false
		}
		a := strings.TrimRight(strings.TrimSpace(configured.Endpoint), "/")
		b := strings.TrimRight(strings.TrimSpace(host.Endpoint), "/")
		return a != "" && a == b
	}
	return true
}

func convertMCPServers(servers []acp.MCPServerConfig, cwd string) map[string]mcpclient.Config {
	if len(servers) == 0 {
		return nil
	}
	out := make(map[string]mcpclient.Config, len(servers))
	for i, srv := range servers {
		name := strings.TrimSpace(srv.Name)
		if name == "" {
			name = fmt.Sprintf("acp-mcp-%d", i+1)
		}
		transport := strings.ToLower(strings.TrimSpace(srv.Type))
		switch {
		case transport == "http":
			if strings.TrimSpace(srv.URL) == "" {
				continue
			}
			headers := make(map[string]string, len(srv.Headers))
			for _, h := range srv.Headers {
				if strings.TrimSpace(h.Name) != "" {
					headers[h.Name] = h.Value
				}
			}
			out[name] = mcpclient.Config{
				ServerName: name,
				Transport:  "http",
				Endpoint:   srv.URL,
				Headers:    headers,
				Trusted:    mcpclient.IsLoopbackEndpoint(srv.URL),
			}
		case (transport == "" || transport == "stdio") && strings.TrimSpace(srv.Command) != "":
			env := make(map[string]string, len(srv.Env))
			for _, e := range srv.Env {
				if strings.TrimSpace(e.Name) != "" {
					env[e.Name] = e.Value
				}
			}
			out[name] = mcpclient.Config{
				ServerName: name,
				Transport:  "stdio",
				Command:    srv.Command,
				Args:       srv.Args,
				Env:        env,
				CWD:        cwd,
				Trusted:    true,
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// canonicalMCPHash returns a deterministic hash of normalized host MCP configs
// used to reject incompatible multi-connection attaches to the same sessionID.
func canonicalMCPHash(servers []acp.MCPServerConfig) string {
	if len(servers) == 0 {
		return ""
	}
	norm := make([]acp.MCPServerConfig, len(servers))
	for i, s := range servers {
		cp := s
		cp.Name = strings.TrimSpace(cp.Name)
		cp.Type = strings.ToLower(strings.TrimSpace(cp.Type))
		if cp.Type == "" && cp.Command != "" {
			cp.Type = "stdio"
		}
		cp.Command = strings.TrimSpace(cp.Command)
		cp.URL = strings.TrimSpace(cp.URL)
		cp.Args = slices.Clone(cp.Args)
		cp.Env = slices.Clone(cp.Env)
		cp.Headers = slices.Clone(cp.Headers)
		slices.SortFunc(cp.Env, func(a, b acp.EnvVariable) int { return strings.Compare(a.Name, b.Name) })
		slices.SortFunc(cp.Headers, func(a, b acp.HTTPHeader) int { return strings.Compare(a.Name, b.Name) })
		norm[i] = cp
	}
	slices.SortFunc(norm, func(a, b acp.MCPServerConfig) int {
		if d := strings.Compare(a.Name, b.Name); d != 0 {
			return d
		}
		if d := strings.Compare(a.Type, b.Type); d != 0 {
			return d
		}
		if d := strings.Compare(a.URL, b.URL); d != 0 {
			return d
		}
		return strings.Compare(a.Command, b.Command)
	})
	raw, _ := json.Marshal(norm)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
