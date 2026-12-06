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

// PreparedModeSwitch holds a pre-built candidate execution runtime constructed
// outside turnAdmissionMu so build failures leave live state and daemon.db untouched.
type PreparedModeSwitch struct {
	Mode              string
	SandboxPolicyJSON string
	SandboxImageRef   string
	PolicyJSON        string
	Tools             []agent.Tool
	System            string
	effPolicy         policy.EffectivePolicy
	allowedBuiltins   []string
	backend           *codingtools.RestrictedHostBackend
	journal           *filejournal.Journal
	cleanupOnce       sync.Once
	committed         bool
}

// Cleanup releases candidate resources if the switch was not committed.
func (p *PreparedModeSwitch) Cleanup() {
	if p == nil {
		return
	}
	p.cleanupOnce.Do(func() {
		if p.committed {
			return
		}
		if p.backend != nil {
			_ = p.backend.Close()
			p.backend = nil
		}
	})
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
	Snapshot() acp.SessionSnapshot
	SetModel(ctx context.Context, modelID string) (acp.SessionSnapshot, error)
	SetThinking(ctx context.Context, level string) (acp.SessionSnapshot, error)
	PrepareModeSwitch(ctx context.Context, modeID string) (*PreparedModeSwitch, error)
	CommitModeSwitch(ctx context.Context, prep *PreparedModeSwitch, beforeSetExec func() error, afterSetExec func(error)) (acp.SessionSnapshot, error)
	PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error
	RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) error
	Resume(ctx context.Context) error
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

// StandardFactoryConfig configures StandardSessionFactory.
type StandardFactoryConfig struct {
	HomeDir               string
	Provider              agent.Provider
	Model                 string
	API                   string
	BaseURL               string
	APIKey                string
	System                string
	DefaultExecMode       string
	DefaultSandboxMode    string
	DefaultSandboxBackend string
	DefaultNetworkAccess  *bool
	SandboxImage          string
	EnableSubagents       bool
	EnableSubagentsSet    bool
	ExtraTools            []agent.Tool
	// AutoRetry controls durablesession's internal retry loop (default false in
	// daemon so transient 429/503 surface cleanly to the durable Supervisor backoff).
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

func normalizeExecMode(raw, fallback string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	if mode == "" {
		mode = strings.ToLower(strings.TrimSpace(fallback))
	}
	if mode == "" {
		mode = "host"
	}
	switch mode {
	case "host", "readonly", "sandbox", "container":
		return mode, nil
	case "ro":
		return "readonly", nil
	default:
		return "", fmt.Errorf("unknown exec mode %q (use host, readonly, sandbox, or container)", raw)
	}
}

func defaultProtectedPaths(sessionDB, journalDir string) []string {
	var paths []string
	if strings.TrimSpace(sessionDB) != "" {
		abs, _ := filepath.Abs(sessionDB)
		stem := strings.TrimSuffix(abs, filepath.Ext(abs))
		paths = append(paths,
			abs,
			abs+"-wal",
			abs+"-shm",
			abs+".dura-owner.lock",
			stem+".subagents",
		)
	}
	if strings.TrimSpace(journalDir) != "" {
		abs, _ := filepath.Abs(journalDir)
		paths = append(paths, abs)
	}
	return paths
}

func filterReadOnlyMCPTools(tools []agent.Tool) []agent.Tool {
	var out []agent.Tool
	for _, t := range tools {
		if t == nil {
			continue
		}
		if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
			out = append(out, t)
		}
	}
	return out
}

func reservedDaemonBuiltinToolNames() []string {
	names, _ := codingtools.ToolNames(codingtools.ModeExecute)
	names = append(names, "spawn_subagents")
	return append(names, orchestrate.ReservedSubagentToolNames()...)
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
		if params.EnableSubagents {
			eff.AgentsEnabled = true
		}
		if eff.Version <= 0 {
			eff.Version = policy.PolicySnapshotVersion
		}
		res.Policy = eff
		return res, nil
	}

	modeRaw := strings.TrimSpace(params.ExecMode)
	if modeRaw != "" {
		if _, err := policy.ParseSandboxMode(modeRaw); err == nil {
			resolveIn.FlagSandboxMode = modeRaw
		} else {
			resolveIn.FlagExecMode = modeRaw
		}
	} else {
		if strings.TrimSpace(f.cfg.DefaultSandboxMode) != "" {
			resolveIn.FlagSandboxMode = f.cfg.DefaultSandboxMode
		} else if strings.TrimSpace(f.cfg.DefaultExecMode) != "" {
			if _, err := policy.ParseSandboxMode(f.cfg.DefaultExecMode); err == nil {
				resolveIn.FlagSandboxMode = f.cfg.DefaultSandboxMode
			} else {
				resolveIn.FlagExecMode = f.cfg.DefaultExecMode
			}
		}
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
		mgr, err = mcpclient.NewManager(ctx, cfgs, mcpclient.WithReservedToolNames(reservedDaemonBuiltinToolNames()...))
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

func (f *StandardSessionFactory) buildToolsForPolicy(
	ctx context.Context,
	params SessionOpenParams,
	eff policy.EffectivePolicy,
	treeMgr *orchestrate.TreeManager,
	mcpTools []agent.Tool,
	createJournal bool,
) (tools []agent.Tool, allowedBuiltins []string, backend *codingtools.RestrictedHostBackend, journal *filejournal.Journal, policyJSON, imageRef string, err error) {
	cwd := params.CWD
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	cwd, err = filepath.Abs(cwd)
	if err != nil {
		return nil, nil, nil, nil, "", "", err
	}

	if eff.ToolFilter.NoTools {
		return nil, nil, nil, nil, "", "", nil
	}

	effectiveMCP := mcpTools
	switch eff.SandboxMode {
	case policy.SandboxReadOnly:
		rb, err := codingtools.NewRestrictedHostBackendWithReadableRoots(cwd, true, eff.ReadableRoots)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		allRO, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		names, err := policy.FilterBuiltinToolNames(allRO, allRO, eff.ToolFilter)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		allowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(rb, names)
			if err != nil {
				return nil, nil, nil, nil, "", "", err
			}
			tools = append(tools, base...)
		}
		// Never leak mutating/untrusted MCP tools in read-only mode.
		effectiveMCP = filterReadOnlyMCPTools(mcpTools)

	case policy.SandboxDangerFullAccess:
		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		allowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.New(cwd, names)
			if err != nil {
				return nil, nil, nil, nil, "", "", err
			}
			if createJournal && strings.TrimSpace(params.JournalDir) != "" {
				j, err := filejournal.Open(cwd, params.JournalDir)
				if err != nil {
					return nil, nil, nil, nil, "", "", err
				}
				journal = j
				base = filejournal.Wrap(base, j)
			} else if !createJournal && strings.TrimSpace(params.JournalDir) != "" {
				// For read-only fingerprint verification, avoid MkdirAll if journalDir doesn't exist yet,
				// but use a temporary journal wrapper so ReplayContained tool types/fingerprints match.
				tmpDir, mkErr := os.MkdirTemp("", "durad-fp-journal-*")
				if mkErr == nil {
					if j, jErr := filejournal.Open(cwd, tmpDir); jErr == nil {
						base = filejournal.Wrap(base, j)
					}
					_ = os.RemoveAll(tmpDir)
				}
			}
			if treeMgr != nil {
				base = orchestrate.WrapParentTools(base, treeMgr, cwd)
			}
			tools = append(tools, base...)
		}

	case policy.SandboxWorkspaceWrite:
		var sbPolicy codingtools.SandboxPolicy
		if eff.IsLegacy() && params.Source != "queue" {
			sbPolicy = codingtools.DefaultSandboxPolicy(cwd)
			sbPolicy.AllowNetwork = eff.NetworkAccess
			sbPolicy.ReadableRoots = slices.Clone(eff.ReadableRoots)
		} else {
			sbPolicy = codingtools.WorkspaceWriteSandboxPolicy(cwd, eff.NetworkAccess, eff.ReadableRoots)
		}
		sbPolicy.ProtectedPaths = append(sbPolicy.ProtectedPaths, defaultProtectedPaths(params.SessionDB, params.JournalDir)...)
		if eff.SandboxBackend == policy.BackendDocker {
			img := firstNonEmpty(eff.SandboxImage, params.SandboxImage, f.cfg.SandboxImage)
			sbPolicy.DockerImageRef = img
		}
		norm, err := codingtools.NormalizeSandboxPolicy(sbPolicy)
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		var runner codingtools.CommandRunner
		if eff.SandboxBackend == policy.BackendDocker {
			if f.cfg.SandboxRunnerFactory != nil {
				runner, err = f.cfg.SandboxRunnerFactory(norm)
			} else {
				runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
					Image:     norm.DockerImageRef,
					SessionID: params.SessionID,
				})
			}
		} else {
			if f.cfg.SandboxRunnerFactory != nil {
				runner, err = f.cfg.SandboxRunnerFactory(norm)
			} else {
				runner, err = codingtools.NewOSSandboxRunner(norm)
			}
		}
		if err != nil {
			return nil, nil, nil, nil, "", "", err
		}
		sb, err := codingtools.NewRestrictedHostBackendWithSandbox(cwd, false, runner, sbPolicy)
		if err != nil {
			_ = runner.Close()
			return nil, nil, nil, nil, "", "", err
		}
		backend = sb
		if b, mErr := json.Marshal(sb.SandboxPolicy()); mErr == nil {
			policyJSON = string(b)
		}
		imageRef = sb.SandboxPolicy().DockerImageRef

		allExec, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			_ = sb.Close()
			return nil, nil, nil, nil, "", "", err
		}
		names, err := policy.FilterBuiltinToolNames(allExec, allExec, eff.ToolFilter)
		if err != nil {
			_ = sb.Close()
			return nil, nil, nil, nil, "", "", err
		}
		allowedBuiltins = names
		if len(names) > 0 {
			base, err := codingtools.NewWithBackend(sb, names)
			if err != nil {
				_ = sb.Close()
				return nil, nil, nil, nil, "", "", err
			}
			if createJournal && strings.TrimSpace(params.JournalDir) != "" {
				j, err := filejournal.Open(cwd, params.JournalDir)
				if err != nil {
					_ = sb.Close()
					return nil, nil, nil, nil, "", "", err
				}
				j.SetTargetValidator(sb.ResolveAuthorizedWriteTarget)
				journal = j
				base = filejournal.Wrap(base, j)
			} else if !createJournal {
				tmpDir, mkErr := os.MkdirTemp("", "durad-fp-journal-*")
				if mkErr == nil {
					if j, jErr := filejournal.Open(cwd, tmpDir); jErr == nil {
						j.SetTargetValidator(sb.ResolveAuthorizedWriteTarget)
						base = filejournal.Wrap(base, j)
					}
					_ = os.RemoveAll(tmpDir)
				}
			}
			if treeMgr != nil {
				base = orchestrate.WrapParentTools(base, treeMgr, cwd)
			}
			tools = append(tools, base...)
		}

	default:
		return nil, nil, nil, nil, "", "", fmt.Errorf("daemon: unsupported sandbox mode %q", eff.SandboxMode)
	}

	tools = append(tools, effectiveMCP...)
	if len(f.cfg.ExtraTools) > 0 {
		tools = append(tools, f.cfg.ExtraTools...)
	}
	if len(params.ExtraTools) > 0 {
		tools = append(tools, params.ExtraTools...)
	}
	if (eff.AgentsEnabled || params.EnableSubagents) && treeMgr != nil {
		tools = append(tools, treeMgr.Tools()...)
	}
	return tools, allowedBuiltins, backend, journal, policyJSON, imageRef, nil
}

type preparedRuntime struct {
	prov               agent.Provider
	model              string
	registry           *provider.Registry
	cwd                string
	resolved           policy.ResolvedConfig
	effPolicy          policy.EffectivePolicy
	policySnapshotJSON string
	sandboxPolicyJSON  string
	imageRef           string
	tools              []agent.Tool
	backend            *codingtools.RestrictedHostBackend
	journal            *filejournal.Journal
	treeMgr            *orchestrate.TreeManager
	mcpMgr             *mcpclient.Manager
	mcpTools           []agent.Tool
	hookAdapter        *hooks.CommandAdapter
	traceRec           *trace.Recorder
	system             string
}

func (r *preparedRuntime) closeResources() error {
	var errs []error
	if r.backend != nil {
		errs = append(errs, r.backend.Close())
		r.backend = nil
	}
	if r.mcpMgr != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		errs = append(errs, r.mcpMgr.Close(ctx))
		cancel()
		r.mcpMgr = nil
	}
	if r.traceRec != nil {
		errs = append(errs, r.traceRec.Close())
		r.traceRec = nil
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
		childMCP = filterReadOnlyMCPTools(mcpTools)
	}
	schemaVer := 1
	if !eff.IsLegacy() {
		schemaVer = 3
	}
	treeCfg := orchestrate.TreeConfig{
		Provider:             prov,
		Model:                model,
		WorkDir:              cwd,
		ParentMode:           eff.StoredModeString(),
		ParentSandboxMode:    string(eff.SandboxMode),
		ParentSandboxBackend: string(eff.SandboxBackend),
		ParentNetworkAccess:  eff.NetworkAccess,
		ParentSandboxImage:   eff.SandboxImage,
		ParentReadableRoots:  eff.ReadableRoots,
		ParentNoBuiltins:     eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
		MaxDepth:             1,
		MCPTools:             childMCP,
		Trace:                traceRec,
		SandboxRunnerFactory: f.cfg.SandboxRunnerFactory,
		EnableV3Roles:        !eff.IsLegacy(),
		SchemaVersion:        schemaVer,
		ChildPreOpenGuard:    NewChildPreOpenGuard(params.AcknowledgedIntents),
	}
	if hookAdapter != nil {
		treeCfg.Hooks = hookAdapter
	}
	treeMgr := orchestrate.NewTreeManager(treeCfg)

	tools, allowedBuiltins, backend, journal, sandboxPolicyJSON, imageRef, err := f.buildToolsForPolicy(ctx, params, eff, treeMgr, mcpTools, createJournal)
	if err != nil {
		if mcpMgr != nil {
			_ = mcpMgr.Close(context.Background())
		}
		if traceRec != nil {
			_ = traceRec.Close()
		}
		return nil, err
	}
	// Sync exact parent built-in tool ceiling onto treeMgr so children never regain excluded tools.
	treeMgr.UpdateRuntimePolicy(orchestrate.TreeRuntimePolicy{
		ParentMode:           eff.StoredModeString(),
		ParentSandboxMode:    string(eff.SandboxMode),
		ParentSandboxBackend: string(eff.SandboxBackend),
		ParentNetworkAccess:  eff.NetworkAccess,
		ParentSandboxImage:   eff.SandboxImage,
		ParentReadableRoots:  eff.ReadableRoots,
		ParentAllowedTools:   allowedBuiltins,
		ParentNoBuiltins:     eff.ToolFilter.NoBuiltins || eff.ToolFilter.NoTools,
		EnableV3Roles:        !eff.IsLegacy(),
		SchemaVersion:        schemaVer,
	})

	system := params.System
	if system == "" {
		system = f.cfg.System
	}
	if createJournal && system == "" && strings.TrimSpace(f.cfg.HomeDir) != "" {
		if res, rErr := resources.LoadWithOptions(cwd, f.cfg.HomeDir, resolved.ProjectTrusted, resources.LoadOptions{}); rErr == nil {
			system = res.SystemPrompt("")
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
		sandboxPolicyJSON:  sandboxPolicyJSON,
		imageRef:           imageRef,
		tools:              tools,
		backend:            backend,
		journal:            journal,
		treeMgr:            treeMgr,
		mcpMgr:             mcpMgr,
		mcpTools:           mcpTools,
		hookAdapter:        hookAdapter,
		traceRec:           traceRec,
		system:             system,
	}, nil
}

// BuildToolCatalog constructs a candidate live tool catalog for fingerprint
// verification using the exact same runtime builder as OpenSession, without
// creating journal directories on disk.
func (f *StandardSessionFactory) BuildToolCatalog(ctx context.Context, params SessionOpenParams) ([]agent.Tool, func() error, error) {
	rt, err := f.prepareRuntime(ctx, params, false)
	if err != nil {
		return nil, nil, err
	}
	return rt.tools, rt.closeResources, nil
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
		Tools:    rt.tools,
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
		_ = rt.closeResources()
		return nil, err
	}

	// Ensure transcript metadata (CWD / ID) is persisted on newly created DBs.
	if params.SessionDB != "" {
		_ = ds.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{
			ID:        params.SessionID,
			CWD:       rt.cwd,
			Timestamp: time.Now().UTC(),
		})
	}

	return &standardManagedSession{
		factory:            f,
		id:                 params.SessionID,
		cwd:                rt.cwd,
		path:               params.SessionDB,
		journalDir:         params.JournalDir,
		provider:           rt.prov,
		registry:           rt.registry,
		system:             rt.system,
		ds:                 ds,
		treeMgr:            rt.treeMgr,
		mcpMgr:             rt.mcpMgr,
		mcpTools:           rt.mcpTools,
		traceRec:           rt.traceRec,
		params:             params,
		mode:               rt.effPolicy.StoredModeString(),
		effPolicy:          rt.effPolicy,
		policySnapshotJSON: rt.policySnapshotJSON,
		policyJSON:         rt.sandboxPolicyJSON,
		imageRef:           rt.imageRef,
		backend:            rt.backend,
		journal:            rt.journal,
	}, nil
}

type policySnapshotProvider interface {
	ActivePolicySnapshot() (int, string)
}

type standardManagedSession struct {
	factory    *StandardSessionFactory
	id         string
	cwd        string
	path       string
	journalDir string
	provider   agent.Provider
	registry   *provider.Registry
	system     string
	ds         *durablesession.Session
	treeMgr    *orchestrate.TreeManager
	mcpMgr     *mcpclient.Manager
	mcpTools   []agent.Tool
	traceRec   *trace.Recorder
	params     SessionOpenParams

	mu                 sync.Mutex
	mode               string
	effPolicy          policy.EffectivePolicy
	policySnapshotJSON string
	policyJSON         string
	imageRef           string
	backend            *codingtools.RestrictedHostBackend
	journal            *filejournal.Journal

	closeOnce sync.Once
	closeErr  error
}

func (s *standardManagedSession) ID() string          { return s.id }
func (s *standardManagedSession) CWD() string         { return s.cwd }
func (s *standardManagedSession) Path() string        { return s.path }
func (s *standardManagedSession) JournalDir() string  { return s.journalDir }
func (s *standardManagedSession) Model() string       { return s.ds.Model() }
func (s *standardManagedSession) Messages() []agent.Message { return s.ds.Messages() }
func (s *standardManagedSession) Abort()              { s.ds.Abort() }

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

func (s *standardManagedSession) PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error {
	return s.ds.PromptMessageWithKey(ctx, turnKey, msg)
}

func (s *standardManagedSession) RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) error {
	return s.ds.RetryFailedTurn(ctx, baseTurnKey, nextAttemptKey)
}

func (s *standardManagedSession) Resume(ctx context.Context) error {
	return s.ds.Resume(ctx)
}

func (s *standardManagedSession) SetModel(_ context.Context, modelID string) (acp.SessionSnapshot, error) {
	if err := s.ds.SetModel(modelID); err != nil {
		return acp.SessionSnapshot{}, err
	}
	if s.treeMgr != nil {
		s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), s.ExecMode(), s.cwd, s.mcpTools)
	}
	return s.Snapshot(), nil
}

func (s *standardManagedSession) SetThinking(_ context.Context, level string) (acp.SessionSnapshot, error) {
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
	if s.treeMgr != nil {
		s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), s.ExecMode(), s.cwd, s.mcpTools)
	}
	return s.Snapshot(), nil
}

func (s *standardManagedSession) PrepareModeSwitch(ctx context.Context, modeID string) (*PreparedModeSwitch, error) {
	s.mu.Lock()
	curPol := s.effPolicy
	s.mu.Unlock()
	nextPol, err := curPol.WithModeSwitch(modeID)
	if err != nil {
		return nil, err
	}
	nextPolJSON, err := nextPol.MarshalSnapshot()
	if err != nil {
		return nil, err
	}
	candParams := s.params
	candParams.ExecMode = nextPol.StoredModeString()
	tools, allowedBuiltins, backend, journal, sandboxPolicyJSON, imageRef, err := s.factory.buildToolsForPolicy(ctx, candParams, nextPol, s.treeMgr, s.mcpTools, true)
	if err != nil {
		return nil, err
	}
	return &PreparedModeSwitch{
		Mode:              nextPol.StoredModeString(),
		SandboxPolicyJSON: sandboxPolicyJSON,
		SandboxImageRef:   imageRef,
		PolicyJSON:        nextPolJSON,
		Tools:             tools,
		System:            s.system,
		effPolicy:         nextPol,
		allowedBuiltins:   allowedBuiltins,
		backend:           backend,
		journal:           journal,
	}, nil
}

func (s *standardManagedSession) CommitModeSwitch(
	_ context.Context,
	prep *PreparedModeSwitch,
	beforeSetExec func() error,
	afterSetExec func(error),
) (acp.SessionSnapshot, error) {
	if prep == nil {
		return acp.SessionSnapshot{}, errors.New("daemon: nil prepared mode switch")
	}
	var oldBackend *codingtools.RestrictedHostBackend
	var drained <-chan struct{}

	err := s.ds.WithTurnAdmissionLock(func(activeOrParked bool) error {
		if activeOrParked {
			return fmt.Errorf("%w: cannot switch execution mode while a turn is active or parked", sdk.ErrBusy)
		}
		if beforeSetExec != nil {
			if err := beforeSetExec(); err != nil {
				return err
			}
		}
		var setErr error
		drained, setErr = s.ds.SetExecution(s.provider, prep.System, prep.Tools)
		if afterSetExec != nil {
			afterSetExec(setErr)
		}
		if setErr != nil {
			return setErr
		}
		s.mu.Lock()
		oldBackend = s.backend
		s.backend = prep.backend
		s.journal = prep.journal
		s.mode = prep.Mode
		s.effPolicy = prep.effPolicy
		s.policySnapshotJSON = prep.PolicyJSON
		s.policyJSON = prep.SandboxPolicyJSON
		s.imageRef = prep.SandboxImageRef
		prep.committed = true
		s.mu.Unlock()

		if s.treeMgr != nil {
			childMCP := s.mcpTools
			if prep.effPolicy.SandboxMode == policy.SandboxReadOnly {
				childMCP = filterReadOnlyMCPTools(s.mcpTools)
			}
			s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), prep.Mode, s.cwd, childMCP)
			schemaVer := 1
			if !prep.effPolicy.IsLegacy() {
				schemaVer = 3
			}
			s.treeMgr.UpdateRuntimePolicy(orchestrate.TreeRuntimePolicy{
				ParentMode:           prep.Mode,
				ParentSandboxMode:    string(prep.effPolicy.SandboxMode),
				ParentSandboxBackend: string(prep.effPolicy.SandboxBackend),
				ParentNetworkAccess:  prep.effPolicy.NetworkAccess,
				ParentSandboxImage:   prep.effPolicy.SandboxImage,
				ParentReadableRoots:  prep.effPolicy.ReadableRoots,
				ParentAllowedTools:   prep.allowedBuiltins,
				ParentNoBuiltins:     prep.effPolicy.ToolFilter.NoBuiltins || prep.effPolicy.ToolFilter.NoTools,
				EnableV3Roles:        !prep.effPolicy.IsLegacy(),
				SchemaVersion:        schemaVer,
			})
		}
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
		prep.Cleanup()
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
	}
}

func (s *standardManagedSession) Close() error {
	s.closeOnce.Do(func() {
		var errs []error
		errs = append(errs, s.ds.Close())
		s.mu.Lock()
		b := s.backend
		s.backend = nil
		s.mu.Unlock()
		if b != nil {
			errs = append(errs, b.Close())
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
		s.mu.Unlock()
		if b != nil {
			errs = append(errs, b.Close())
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
