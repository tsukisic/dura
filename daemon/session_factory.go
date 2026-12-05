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

	"github.com/tsukisic/gopi/acp"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/filejournal"
	"github.com/tsukisic/gopi/mcpclient"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
)

// SessionOpenParams configures opening or creating a managed durable session.
type SessionOpenParams struct {
	SessionID           string
	SessionDB           string
	JournalDir          string
	CWD                 string
	ExecMode            string
	SandboxImage        string
	Model               string
	System              string
	MCPServers          []acp.MCPServerConfig
	Owner               *durable.OwnerHandle
	AcknowledgedIntents map[string]bool
	EnableSubagents     bool
	ExtraTools          []agent.Tool
}

// PreparedModeSwitch holds a pre-built candidate execution runtime constructed
// outside turnAdmissionMu so build failures leave live state and daemon.db untouched.
type PreparedModeSwitch struct {
	Mode              string
	SandboxPolicyJSON string
	SandboxImageRef   string
	Tools             []agent.Tool
	System            string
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
	Provider        agent.Provider
	Model           string
	API             string
	BaseURL         string
	APIKey          string
	System          string
	DefaultExecMode string
	SandboxImage    string
	EnableSubagents bool
	ExtraTools      []agent.Tool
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
	if strings.TrimSpace(cfg.DefaultExecMode) == "" {
		cfg.DefaultExecMode = "host"
	}
	return &StandardSessionFactory{cfg: cfg}
}

func (f *StandardSessionFactory) resolveProviderAndModel(requestedModel string) (agent.Provider, string, error) {
	model := strings.TrimSpace(requestedModel)
	if model == "" {
		model = strings.TrimSpace(f.cfg.Model)
	}
	if f.cfg.Provider != nil {
		if model == "" {
			model = "default"
		}
		return f.cfg.Provider, model, nil
	}
	api := strings.TrimSpace(f.cfg.API)
	if api == "" {
		api = strings.TrimSpace(os.Getenv("GOPI_API"))
	}
	if api == "" {
		api = "openai-completions"
	}
	baseURL := strings.TrimSpace(f.cfg.BaseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("GOPI_BASE_URL"))
	}
	apiKey := strings.TrimSpace(f.cfg.APIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("GOPI_API_KEY"))
	}
	if model == "" {
		model = strings.TrimSpace(os.Getenv("GOPI_MODEL"))
	}
	if baseURL == "" || model == "" {
		return nil, "", errors.New("daemon: model and provider/base-url are required")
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
		return nil, "", err
	}
	return prov, model, nil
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
			abs+".gopi-owner.lock",
			stem+".subagents",
		)
	}
	if strings.TrimSpace(journalDir) != "" {
		abs, _ := filepath.Abs(journalDir)
		paths = append(paths, abs)
	}
	return paths
}

func (f *StandardSessionFactory) buildRuntimeTools(
	ctx context.Context,
	params SessionOpenParams,
	treeMgr *orchestrate.TreeManager,
	mcpTools []agent.Tool,
	createJournal bool,
) (tools []agent.Tool, backend *codingtools.RestrictedHostBackend, journal *filejournal.Journal, policyJSON, imageRef string, err error) {
	mode, err := normalizeExecMode(params.ExecMode, f.cfg.DefaultExecMode)
	if err != nil {
		return nil, nil, nil, "", "", err
	}
	cwd := params.CWD
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	cwd, err = filepath.Abs(cwd)
	if err != nil {
		return nil, nil, nil, "", "", err
	}

	switch mode {
	case "readonly":
		rb, err := codingtools.NewRestrictedHostBackend(cwd, true)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		names, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		base, err := codingtools.NewWithBackend(rb, names)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		tools = append(tools, base...)

	case "host":
		names, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		base, err := codingtools.New(cwd, names)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		if createJournal && strings.TrimSpace(params.JournalDir) != "" {
			j, err := filejournal.Open(cwd, params.JournalDir)
			if err != nil {
				return nil, nil, nil, "", "", err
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

	case "sandbox", "container":
		policy := codingtools.DefaultSandboxPolicy(cwd)
		policy.ProtectedPaths = append(policy.ProtectedPaths, defaultProtectedPaths(params.SessionDB, params.JournalDir)...)
		if mode == "container" {
			img := strings.TrimSpace(params.SandboxImage)
			if img == "" {
				img = strings.TrimSpace(f.cfg.SandboxImage)
			}
			policy.DockerImageRef = img
		}
		norm, err := codingtools.NormalizeSandboxPolicy(policy)
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		var runner codingtools.CommandRunner
		if mode == "sandbox" {
			if f.cfg.SandboxRunnerFactory != nil {
				runner, err = f.cfg.SandboxRunnerFactory(norm)
			} else {
				runner, err = codingtools.NewOSSandboxRunner(norm)
			}
		} else {
			runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
				Image:     norm.DockerImageRef,
				SessionID: params.SessionID,
			})
		}
		if err != nil {
			return nil, nil, nil, "", "", err
		}
		sb, err := codingtools.NewRestrictedHostBackendWithSandbox(cwd, false, runner, policy)
		if err != nil {
			_ = runner.Close()
			return nil, nil, nil, "", "", err
		}
		backend = sb
		if b, mErr := json.Marshal(sb.SandboxPolicy()); mErr == nil {
			policyJSON = string(b)
		}
		imageRef = sb.SandboxPolicy().DockerImageRef

		names, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			_ = sb.Close()
			return nil, nil, nil, "", "", err
		}
		base, err := codingtools.NewWithBackend(sb, names)
		if err != nil {
			_ = sb.Close()
			return nil, nil, nil, "", "", err
		}
		if createJournal && strings.TrimSpace(params.JournalDir) != "" {
			j, err := filejournal.Open(cwd, params.JournalDir)
			if err != nil {
				_ = sb.Close()
				return nil, nil, nil, "", "", err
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

	tools = append(tools, mcpTools...)
	if len(f.cfg.ExtraTools) > 0 {
		tools = append(tools, f.cfg.ExtraTools...)
	}
	if len(params.ExtraTools) > 0 {
		tools = append(tools, params.ExtraTools...)
	}
	if (f.cfg.EnableSubagents || params.EnableSubagents) && treeMgr != nil {
		tools = append(tools, treeMgr.Tools()...)
	}
	return tools, backend, journal, policyJSON, imageRef, nil
}

// BuildToolCatalog constructs a candidate live tool catalog for fingerprint
// verification without creating journal directories on disk.
func (f *StandardSessionFactory) BuildToolCatalog(ctx context.Context, params SessionOpenParams) ([]agent.Tool, func() error, error) {
	prov, model, err := f.resolveProviderAndModel(params.Model)
	if err != nil {
		return nil, nil, err
	}
	mode, err := normalizeExecMode(params.ExecMode, f.cfg.DefaultExecMode)
	if err != nil {
		return nil, nil, err
	}
	var treeMgr *orchestrate.TreeManager
	if f.cfg.EnableSubagents || params.EnableSubagents {
		treeMgr = orchestrate.NewTreeManager(orchestrate.TreeConfig{
			Provider:             prov,
			Model:                model,
			WorkDir:              params.CWD,
			ParentMode:           mode,
			MaxDepth:             1,
			SandboxRunnerFactory: f.cfg.SandboxRunnerFactory,
			ChildPreOpenGuard:    NewChildPreOpenGuard(params.AcknowledgedIntents),
		})
	}
	tools, backend, _, _, _, err := f.buildRuntimeTools(ctx, params, treeMgr, nil, false)
	if err != nil {
		return nil, nil, err
	}
	closer := func() error {
		if backend != nil {
			return backend.Close()
		}
		return nil
	}
	return tools, closer, nil
}

// OpenSession opens or creates a ManagedSession, consuming params.Owner if supplied.
func (f *StandardSessionFactory) OpenSession(ctx context.Context, params SessionOpenParams) (ManagedSession, error) {
	prov, model, err := f.resolveProviderAndModel(params.Model)
	if err != nil {
		return nil, err
	}
	mode, err := normalizeExecMode(params.ExecMode, f.cfg.DefaultExecMode)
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
	params.ExecMode = mode

	if strings.TrimSpace(params.SessionDB) != "" {
		if err := os.MkdirAll(filepath.Dir(params.SessionDB), 0o700); err != nil {
			return nil, err
		}
	}

	var mcpMgr *mcpclient.Manager
	var mcpTools []agent.Tool
	if len(params.MCPServers) > 0 {
		cfgs := convertMCPServers(params.MCPServers, cwd)
		if len(cfgs) > 0 {
			mcpMgr, err = mcpclient.NewManager(ctx, cfgs)
			if err != nil {
				return nil, fmt.Errorf("daemon: discover host MCP servers: %w", err)
			}
			mcpTools = mcpMgr.Tools()
		}
	}

	treeMgr := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider:             prov,
		Model:                model,
		WorkDir:              cwd,
		ParentMode:           mode,
		MaxDepth:             1,
		SandboxRunnerFactory: f.cfg.SandboxRunnerFactory,
		ChildPreOpenGuard:    NewChildPreOpenGuard(params.AcknowledgedIntents),
	})

	tools, backend, journal, policyJSON, imageRef, err := f.buildRuntimeTools(ctx, params, treeMgr, mcpTools, true)
	if err != nil {
		if mcpMgr != nil {
			_ = mcpMgr.Close(context.Background())
		}
		return nil, err
	}

	system := params.System
	if system == "" {
		system = f.cfg.System
	}
	controls := sdk.NewControls(f.cfg.AutoRetry)
	cfg := sdk.Config{
		CWD:      cwd,
		Provider: prov,
		Controls: controls,
		Model:    model,
		System:   system,
		Tools:    tools,
	}
	sOpts := treeMgr.SessionOptions()

	var ds *durablesession.Session
	if params.Owner != nil {
		ds, err = durablesession.OpenWithOwner(ctx, params.Owner, cfg, sOpts)
	} else {
		ds, err = durablesession.OpenWithOptions(ctx, params.SessionDB, cfg, sOpts)
	}
	if err != nil {
		if backend != nil {
			_ = backend.Close()
		}
		if mcpMgr != nil {
			_ = mcpMgr.Close(context.Background())
		}
		return nil, err
	}

	// Ensure transcript metadata (CWD / ID) is persisted on newly created DBs.
	if params.SessionDB != "" {
		_ = ds.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{
			ID:        params.SessionID,
			CWD:       cwd,
			Timestamp: time.Now().UTC(),
		})
	}

	return &standardManagedSession{
		factory:    f,
		id:         params.SessionID,
		cwd:        cwd,
		path:       params.SessionDB,
		journalDir: params.JournalDir,
		provider:   prov,
		system:     system,
		ds:         ds,
		treeMgr:    treeMgr,
		mcpMgr:     mcpMgr,
		mcpTools:   mcpTools,
		params:     params,
		mode:       mode,
		policyJSON: policyJSON,
		imageRef:   imageRef,
		backend:    backend,
		journal:    journal,
	}, nil
}

type standardManagedSession struct {
	factory    *StandardSessionFactory
	id         string
	cwd        string
	path       string
	journalDir string
	provider   agent.Provider
	system     string
	ds         *durablesession.Session
	treeMgr    *orchestrate.TreeManager
	mcpMgr     *mcpclient.Manager
	mcpTools   []agent.Tool
	params     SessionOpenParams

	mu         sync.Mutex
	mode       string
	policyJSON string
	imageRef   string
	backend    *codingtools.RestrictedHostBackend
	journal    *filejournal.Journal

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
	target, err := normalizeExecMode(modeID, s.ExecMode())
	if err != nil {
		return nil, err
	}
	candParams := s.params
	candParams.ExecMode = target
	tools, backend, journal, policyJSON, imageRef, err := s.factory.buildRuntimeTools(ctx, candParams, s.treeMgr, s.mcpTools, true)
	if err != nil {
		return nil, err
	}
	return &PreparedModeSwitch{
		Mode:              target,
		SandboxPolicyJSON: policyJSON,
		SandboxImageRef:   imageRef,
		Tools:             tools,
		System:            s.system,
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
		s.policyJSON = prep.SandboxPolicyJSON
		s.imageRef = prep.SandboxImageRef
		prep.committed = true
		s.mu.Unlock()

		if s.treeMgr != nil {
			s.treeMgr.UpdateConfig(s.provider, s.ds.Model(), prep.Mode, s.cwd, s.mcpTools)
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
	curMode := s.ExecMode()
	curModel := s.Model()
	return acp.SessionSnapshot{
		Modes: &acp.SessionModeState{
			CurrentModeID: curMode,
			AvailableModes: []acp.SessionMode{
				{ID: "host", Name: "Host", Description: "Full tool access within workspace"},
				{ID: "sandbox", Name: "Sandbox", Description: "OS-sandboxed execution within workspace"},
				{ID: "container", Name: "Container", Description: "Docker container-isolated execution"},
				{ID: "readonly", Name: "Read-only", Description: "Restricted read-only workspace tools"},
			},
		},
		Models: &acp.SessionModelState{
			CurrentModelID: curModel,
			AvailableModels: []acp.ModelInfo{
				{ModelID: curModel, Name: curModel},
			},
		},
		ConfigOptions: []acp.SessionConfigOption{
			{
				ID:           "model",
				Name:         "Model",
				Category:     "model",
				Type:         "select",
				CurrentValue: curModel,
				Options:      []acp.SessionConfigSelectOption{{Value: curModel, Name: curModel}},
			},
			{
				ID:           "mode",
				Name:         "Execution mode",
				Category:     "mode",
				Type:         "select",
				CurrentValue: curMode,
				Options: []acp.SessionConfigSelectOption{
					{Value: "host", Name: "Host"},
					{Value: "sandbox", Name: "Sandbox"},
					{Value: "container", Name: "Container"},
					{Value: "readonly", Name: "Read-only"},
				},
			},
		},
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
