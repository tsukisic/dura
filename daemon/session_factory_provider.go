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
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/trace"
)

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
		// Never trust OpenSandbox targets from snapshots or allow queue runs
		// to enable sandbox_exec; reconcile strictly against user settings.
		isQueue := strings.EqualFold(source, "queue")
		if isQueue || eff.OpenSandbox == nil || !eff.OpenSandbox.Enabled || res.OpenSandboxConnection == nil {
			eff.OpenSandbox = nil
			res.OpenSandboxConnection = nil
		} else if eff.OpenSandbox.ConfigHash != res.OpenSandboxConnection.ConfigHash() {
			return policy.ResolvedConfig{}, errors.New("daemon: persisted openSandbox configHash does not match current user settings")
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
	approvalMode policy.ApprovalMode,
	openSandbox *policy.OpenSandboxConnection,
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

	effectiveApproval := approvalMode
	// Fingerprint catalogs are built without persisted approval mode; for
	// non-queue sessions whose reconciled policy enables OpenSandbox, keep the
	// catalog a superset of interactive sessions so recovery verifies cleanly.
	if !createJournal && !strings.EqualFold(params.Source, "queue") && effectiveApproval == policy.ApprovalAuto && eff.OpenSandbox != nil && eff.OpenSandbox.Enabled {
		effectiveApproval = policy.ApprovalExternal
	}

	return toolruntime.Build(ctx, toolruntime.BuildRequest{
		CWD:              params.CWD,
		Policy:           eff,
		ApprovalMode:     effectiveApproval,
		OpenSandbox:      openSandbox,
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
