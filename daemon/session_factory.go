package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	SessionID             string
	SessionDB             string
	JournalDir            string
	CWD                   string
	Source                string // "acp" | "queue" | ""
	ExecMode              string
	SandboxImage          string
	Model                 string
	System                string
	MCPServers            []acp.MCPServerConfig
	AdditionalDirectories []string
	Policy                *policy.EffectivePolicy
	Owner                 *durable.OwnerHandle
	AcknowledgedIntents   map[string]bool
	EnableSubagents       bool
	ExtraTools            []agent.Tool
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
	SandboxImageRef      string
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
	SandboxImageRef() string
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
	HomeDir               string
	Provider              agent.Provider
	Model                 string
	API                   string
	BaseURL               string
	APIKey                string
	System                string
	DefaultSandboxMode    string
	DefaultSandboxBackend string
	DefaultNetworkAccess  *bool
	SandboxImage          string
	EnableSubagents       bool
	EnableSubagentsSet    bool
	ExtraTools            []agent.Tool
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

func (f *StandardSessionFactory) loadModelRegistry(ctx context.Context) (*provider.Registry, error) {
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
	modelPath := provider.ModelConfigPath(homeDir)
	if _, err := os.Stat(modelPath); err != nil {
		return nil, errors.New("daemon: model and provider/base-url are required")
	}
	discCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	reg, _, err := provider.LoadDiscoveredRegistry(discCtx, modelPath)
	if err != nil || reg == nil {
		reg, err = provider.LoadRegistry(modelPath)
		if err != nil || reg == nil {
			return nil, fmt.Errorf("daemon: load models.json: %w", err)
		}
	}
	return reg, nil
}

func (f *StandardSessionFactory) resolveProviderAndModel(ctx context.Context, requestedModel string) (agent.Provider, string, *provider.Registry, error) {
	model := strings.TrimSpace(requestedModel)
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
		reg, regErr := f.loadModelRegistry(ctx)
		if regErr != nil {
			return nil, "", nil, errors.New("daemon: model and provider/base-url are required")
		}
		if model == "" {
			if ep := reg.DefaultEndpoint(); ep != "" {
				model = strings.TrimSpace(reg.PreferredEndpointModel(ep))
			}
			if model == "" {
				if listed := reg.List(); len(listed) > 0 {
					model = listed[0].Selector()
				}
			}
		}
		if model == "" {
			return nil, "", nil, errors.New("daemon: model and provider/base-url are required")
		}
		if _, err := reg.Resolve(model); err != nil {
			return nil, "", nil, err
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

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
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
		FlagSandboxBackend:    f.cfg.DefaultSandboxBackend,
		FlagNetworkAccess:     f.cfg.DefaultNetworkAccess,
		FlagSandboxImage:      firstNonEmpty(params.SandboxImage, f.cfg.SandboxImage),
		AdditionalDirectories: params.AdditionalDirectories,
	}
	if params.EnableSubagents {
		v := true
		resolveIn.FlagSubagents = &v
	} else if f.cfg.EnableSubagentsSet {
		v := f.cfg.EnableSubagents
		resolveIn.FlagSubagents = &v
	} else if f.cfg.EnableSubagents {
		v := true
		resolveIn.FlagSubagents = &v
	}

	if params.Policy != nil {
		// Resolve user/trusted extensions (MCP/hooks/trust) while keeping the exact persisted policy.
		res, err := policy.Resolve(resolveIn)
		if err != nil {
			// Fall back cleanly if resolve flags fail, keeping persisted policy authoritative.
			res = policy.ResolvedConfig{}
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

	modeRaw := strings.TrimSpace(params.ExecMode)
	if modeRaw != "" {
		sm, sb, err := policy.DecodeStoredMode(modeRaw)
		if err != nil {
			return policy.ResolvedConfig{}, err
		}
		resolveIn.FlagSandboxMode = string(sm)
		// Only apply legacy-inferred backend (e.g. "container" -> docker) when
		// daemon/caller has not explicitly configured SandboxBackend, and do not
		// let legacy "sandbox" override an explicit docker backend setting.
		if sb == policy.BackendDocker && resolveIn.FlagSandboxBackend == "" {
			resolveIn.FlagSandboxBackend = string(sb)
		}
	} else if strings.TrimSpace(f.cfg.DefaultSandboxMode) != "" {
		resolveIn.FlagSandboxMode = f.cfg.DefaultSandboxMode
	}
	return policy.Resolve(resolveIn)
}

func (f *StandardSessionFactory) connectSessionMCP(
	ctx context.Context,
	resolved policy.ResolvedConfig,
	hostMCP []acp.MCPServerConfig,
	cwd string,
) (*mcpclient.Manager, []agent.Tool, error) {
	cfgs := make(map[string]mcpclient.Config, len(resolved.MCPServers)+len(hostMCP))
	for name, cfg := range resolved.MCPServers {
		cfgs[name] = cfg
	}
	for name, cfg := range convertMCPServers(hostMCP, cwd) {
		cfgs[name] = cfg
	}
	var mgr *mcpclient.Manager
	if len(cfgs) > 0 || strings.TrimSpace(resolved.Policy.MCPURL) != "" {
		var err error
		mgr, err = mcpclient.NewManager(ctx, cfgs, mcpclient.WithReservedToolNames(toolruntime.ReservedBuiltinToolNames()...))
		if err != nil {
			return nil, nil, fmt.Errorf("daemon: discover MCP servers: %w", err)
		}
		if mcpURL := strings.TrimSpace(resolved.Policy.MCPURL); mcpURL != "" {
			c, err := mcpclient.New(mcpclient.Config{
				Endpoint:    mcpURL,
				Trusted:     true,
				BearerToken: os.Getenv(strings.TrimSpace(resolved.Policy.MCPTokenEnv)),
			})
			if err == nil {
				if err := c.Initialize(ctx); err == nil {
					if tools, err := c.Tools(ctx); err == nil {
						if err := mgr.AttachClient("mcp-url", c, tools); err != nil {
							_ = c.Close(context.Background())
						}
					} else {
						_ = c.Close(context.Background())
					}
				} else {
					_ = c.Close(context.Background())
				}
			}
		}
		return mgr, mgr.Tools(), nil
	}
	return nil, nil, nil
}

func (f *StandardSessionFactory) buildCandidate(
	ctx context.Context,
	params SessionOpenParams,
	eff policy.EffectivePolicy,
	treeMgr *orchestrate.TreeManager,
	mcpTools []agent.Tool,
	createJournal bool,
) (*toolruntime.Candidate, error) {
	extraTools := make([]agent.Tool, 0, len(f.cfg.ExtraTools)+len(params.ExtraTools))
	extraTools = append(extraTools, f.cfg.ExtraTools...)
	extraTools = append(extraTools, params.ExtraTools...)

	var openJournal toolruntime.JournalOpener
	if createJournal {
		openJournal = func(dir string) (*filejournal.Journal, string, bool, error) {
			if strings.TrimSpace(params.JournalDir) == "" {
				return nil, "", false, nil
			}
			j, err := filejournal.Open(dir, params.JournalDir)
			if err != nil {
				return nil, "", false, err
			}
			return j, "", false, nil
		}
	} else {
		openJournal = func(dir string) (*filejournal.Journal, string, bool, error) {
			if eff.SandboxMode == policy.SandboxDangerFullAccess && strings.TrimSpace(params.JournalDir) == "" {
				return nil, "", false, nil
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

	var protectedPaths []string
	if strings.TrimSpace(params.SessionDB) != "" {
		var err error
		protectedPaths, err = durable.DatabaseProtectedPaths(ctx, params.SessionDB)
		if err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(params.JournalDir) != "" {
		journal, err := filepath.Abs(params.JournalDir)
		if err != nil {
			return nil, err
		}
		protectedPaths = append(protectedPaths, journal)
	}

	return toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD:                 params.CWD,
		Policy:              eff,
		Source:              params.Source,
		SessionID:           params.SessionID,
		ProtectedPaths:      protectedPaths,
		FallbackDockerImage: firstNonEmpty(params.SandboxImage, f.cfg.SandboxImage),
		TreeManager:         treeMgr,
		EnableSubagents:     eff.AgentsEnabled,
		MCPTools:            mcpTools,
		ExtraTools:          extraTools,
		OpenJournal:         openJournal,
		SandboxRunner:       runnerFn,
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
	explicitSystem     bool
}

func (r *preparedRuntime) closeResources(ctx context.Context) error {
	var errs []error
	backend, _, tempDir, owned := r.cand.TakeResources()
	if backend != nil {
		errs = append(errs, backend.Close())
	}
	if owned && tempDir != "" {
		errs = append(errs, os.RemoveAll(tempDir))
	}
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
	prov, model, reg, err := f.resolveProviderAndModel(ctx, params.Model)
	if err != nil {
		return nil, err
	}
	cwd := params.CWD
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	cwd, err = filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	params.CWD = cwd

	resolved, err := f.resolveSessionPolicy(params, cwd)
	if err != nil {
		return nil, err
	}
	eff := resolved.Policy
	policySnapshotJSON, err := eff.MarshalSnapshot()
	if err != nil {
		return nil, err
	}

	mcpMgr, mcpTools, err := f.connectSessionMCP(ctx, resolved, params.MCPServers, cwd)
	if err != nil {
		return nil, err
	}

	var traceRec *trace.Recorder
	if createJournal && strings.TrimSpace(eff.TraceFile) != "" {
		if rec, tErr := trace.OpenRecorder(eff.TraceFile); tErr == nil {
			traceRec = rec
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
	treeCfg := orchestrate.TreeConfig{
		Provider:             prov,
		Model:                model,
		WorkDir:              cwd,
		SessionDB:            params.SessionDB,
		JournalDir:           params.JournalDir,
		ParentMode:           treePol.ParentMode,
		ParentSandboxMode:    treePol.ParentSandboxMode,
		ParentSandboxBackend: treePol.ParentSandboxBackend,
		ParentNetworkAccess:  treePol.ParentNetworkAccess,
		ParentSandboxImage:   treePol.ParentSandboxImage,
		ParentReadableRoots:  treePol.ParentReadableRoots,
		ParentNoBuiltins:     treePol.ParentNoBuiltins,
		MaxDepth:             1,
		MCPTools:             childMCP,
		Trace:                traceRec,
		SandboxRunnerFactory: f.cfg.SandboxRunnerFactory,
		EnableV3Roles:        treePol.EnableV3Roles,
		SchemaVersion:        treePol.SchemaVersion,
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

	system := params.System
	if system == "" {
		system = f.cfg.System
	}
	explicitSystem := system != ""
	if createJournal {
		if !explicitSystem {
			system = f.assembleSystemPrompt(cwd, resolved.ProjectTrusted, cand.Tools, mcpMgr)
		} else if deferredBlock := mcpclient.FormatDeferredCatalogBlock(cand.Tools); deferredBlock != "" {
			system += "\n\n" + deferredBlock + "\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
		}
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
		explicitSystem:     explicitSystem,
	}, nil
}

func (f *StandardSessionFactory) assembleSystemPrompt(cwd string, projectTrusted bool, tools []agent.Tool, mcpMgr *mcpclient.Manager) string {
	var res *resources.Resources
	if strings.TrimSpace(f.cfg.HomeDir) != "" {
		if loaded, err := resources.LoadWithOptions(cwd, f.cfg.HomeDir, projectTrusted, resources.LoadOptions{}); err == nil {
			res = loaded
		}
	}
	return toolruntime.AssembleSystemPrompt(res, tools, mcpMgr)
}

// BuildToolCatalog constructs a candidate live tool catalog for fingerprint
// verification using the exact same runtime builder as OpenSession, without
// creating journal directories on disk.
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
		if journal == nil && rec.Mode != "readonly" && rec.Mode != "explorer" {
			j, tempDir, err := openFingerprintJournal(ctx, rt.cwd)
			if err != nil {
				return ToolCandidate{}, nil, errors.Join(err, closeAll())
			}
			journal = j
			rt.treeMgr.SetJournal(j)
			closers = append(closers, func() error { return os.RemoveAll(tempDir) })
		}
		childTools, closer, err := rt.treeMgr.BuildChildToolCatalog(ctx, rec)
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
	rt, err := f.prepareRuntime(ctx, params, true)
	if err != nil {
		return nil, err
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
	sOpts := rt.treeMgr.SessionOptions()
	if rt.hookAdapter != nil {
		sOpts.Hooks = rt.hookAdapter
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
		_ = ds.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{
			ID:        params.SessionID,
			CWD:       rt.cwd,
			Timestamp: time.Now().UTC(),
		})
	}

	backend, journal, _, _ := rt.cand.TakeResources()
	return &standardManagedSession{
		factory:            f,
		id:                 params.SessionID,
		cwd:                rt.cwd,
		path:               params.SessionDB,
		journalDir:         params.JournalDir,
		provider:           rt.prov,
		registry:           rt.registry,
		system:             rt.system,
		explicitSystem:     rt.explicitSystem,
		projectTrusted:     rt.resolved.ProjectTrusted,
		ds:                 ds,
		treeMgr:            rt.treeMgr,
		mcpMgr:             rt.mcpMgr,
		mcpTools:           rt.mcpTools,
		traceRec:           rt.traceRec,
		params:             params,
		mode:               rt.effPolicy.StoredModeString(),
		effPolicy:          rt.effPolicy,
		policySnapshotJSON: rt.policySnapshotJSON,
		policyJSON:         rt.cand.SandboxPolicyJSON,
		imageRef:           rt.cand.SandboxImageRef,
		tools:              slices.Clone(rt.cand.Tools),
		backend:            backend,
		journal:            journal,
	}, nil
}

type policySnapshotProvider interface {
	ActivePolicySnapshot() (int, string)
}

type slashCommandSession interface {
	EffectivePolicy() policy.EffectivePolicy
	Provider() agent.Provider
	Tools() []agent.Tool
	AppendRecalledContext(ctx context.Context, query, summary string) error
	TranscriptStateSnapshot() durablesession.TranscriptStateSnapshot
	ForkFrom(ctx context.Context, expectedHead, entryID string) error
}

type standardManagedSession struct {
	factory        *StandardSessionFactory
	id             string
	cwd            string
	path           string
	journalDir     string
	provider       agent.Provider
	registry       *provider.Registry
	system         string
	explicitSystem bool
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
	imageRef           string
	tools              []agent.Tool
	backend            *codingtools.RestrictedHostBackend
	extraBackends      []*codingtools.RestrictedHostBackend
	journal            *filejournal.Journal
	taintedErr         error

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

func (s *standardManagedSession) SandboxImageRef() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.imageRef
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

func (s *standardManagedSession) WaitForBackgroundIdle(ctx context.Context) error {
	return s.ds.WaitForBackgroundIdle(ctx)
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
	s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), s.effPolicy.StoredModeString(), s.cwd, childMCP)
}

func (s *standardManagedSession) SetModel(_ context.Context, modelID string) (acp.SessionSnapshot, error) {
	if err := s.checkTainted(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	if err := s.ds.SetModel(modelID); err != nil {
		return acp.SessionSnapshot{}, err
	}
	s.mu.Lock()
	s.syncTreeConfigLocked()
	s.mu.Unlock()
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
	candParams := s.params
	candParams.ExecMode = nextPol.StoredModeString()
	candParams.EnableSubagents = nextPol.AgentsEnabled
	cand, err := s.factory.buildCandidate(ctx, candParams, nextPol, s.treeMgr, s.mcpTools, true)
	if err != nil {
		return nil, err
	}
	var nextSystem string
	if !s.explicitSystem {
		nextSystem = s.factory.assembleSystemPrompt(s.cwd, s.projectTrusted, cand.Tools, s.mcpMgr)
	} else {
		baseSys := s.params.System
		if baseSys == "" {
			baseSys = s.factory.cfg.System
		}
		nextSystem = baseSys
		if deferredBlock := mcpclient.FormatDeferredCatalogBlock(cand.Tools); deferredBlock != "" {
			nextSystem += "\n\n" + deferredBlock + "\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
		}
	}
	return &PreparedModeSwitch{
		Mode:                 nextPol.StoredModeString(),
		SandboxPolicyJSON:    cand.SandboxPolicyJSON,
		SandboxImageRef:      cand.SandboxImageRef,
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
	_ context.Context,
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
		prevSystem := s.system
		prevTools := slices.Clone(s.tools)
		s.mu.Unlock()
		if prep.hasBasePolicyVersion && prep.basePolicyVersion != curVer {
			return errPolicyVersionConflict
		}
		if beforeSetExec != nil {
			if err := beforeSetExec(); err != nil {
				return err
			}
		}
		var setErr error
		drained, setErr = s.setExecution(s.provider, prep.System, prep.Tools)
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
		oldBackend = s.backend
		s.backend = backend
		s.journal = journal
		if s.treeMgr != nil {
			s.treeMgr.SetJournal(s.journal)
		}
		s.system = prep.System
		s.mode = prep.Mode
		s.effPolicy = prep.effPolicy
		s.policySnapshotJSON = prep.PolicyJSON
		s.policyJSON = prep.SandboxPolicyJSON
		s.imageRef = prep.SandboxImageRef
		s.tools = slices.Clone(prep.Tools)
		s.policyVersion++
		s.mu.Unlock()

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
			_ = oldBackend.Close()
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
		if listed := s.registry.List(); len(listed) > 0 {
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
	var contextWindow int64
	if cw, ok := s.provider.(interface{ ModelContextWindow(string) int }); ok {
		contextWindow = int64(cw.ModelContextWindow(curModel))
	} else if s.registry != nil {
		if resolvedModel, err := s.registry.Resolve(curModel); err == nil {
			contextWindow = int64(resolvedModel.ContextWindow)
		}
	}
	return acp.SessionSnapshot{
		Modes: &acp.SessionModeState{
			CurrentModeID: curMode,
			AvailableModes: []acp.SessionMode{
				{ID: string(policy.SandboxWorkspaceWrite), Name: "Workspace Write", Description: "OS/container-sandboxed execution confined to workspace"},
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

func (s *standardManagedSession) Close() error {
	s.closeOnce.Do(func() {
		var errs []error
		errs = append(errs, s.ds.Close())
		s.mu.Lock()
		b := s.backend
		s.backend = nil
		extras := s.extraBackends
		s.extraBackends = nil
		s.mu.Unlock()
		if b != nil {
			errs = append(errs, b.Close())
		}
		for _, eb := range extras {
			if eb != nil {
				errs = append(errs, eb.Close())
			}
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
	return s.closeErr
}

func (s *standardManagedSession) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	var (
		retained *durable.OwnerHandle
		didRun   bool
	)
	s.closeOnce.Do(func() {
		didRun = true
		var errs []error
		var retErr error
		retained, retErr = s.ds.CloseRetainingOwnership()
		errs = append(errs, retErr)
		s.mu.Lock()
		b := s.backend
		s.backend = nil
		extras := s.extraBackends
		s.extraBackends = nil
		s.mu.Unlock()
		if b != nil {
			errs = append(errs, b.Close())
		}
		for _, eb := range extras {
			if eb != nil {
				errs = append(errs, eb.Close())
			}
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
	if !didRun {
		return nil, durable.ErrClosed
	}
	return retained, s.closeErr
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
				Trusted:    true,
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
