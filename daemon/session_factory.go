package daemon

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
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/procmanager"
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

	cand, err := f.buildCandidate(ctx, params, eff, resolved.ApprovalMode, resolved.OpenSandboxConnection, treeMgr, mcpTools, createJournal)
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
		openSandboxConn:    rt.resolved.OpenSandboxConnection.Clone(),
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

	prevOnOpen := sOpts.OnOpen
	sOpts.OnOpen = func(ds *durablesession.Session) error {
		// The background scheduler starts after OnOpen. Restore the persisted
		// model into TreeManager before AttachSession/startup so recovered
		// background subagents cannot resolve an empty child model and fault.
		if restored := ds.Model(); restored != "" && restored != rt.model {
			rt.treeMgr.UpdateConfig(rt.prov, restored, "", nil)
		}
		if prevOnOpen != nil {
			return prevOnOpen(ds)
		}
		return nil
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
	// A restored session may carry a persisted model even when the open call
	// supplied no model (for example DuraLocal sessions with deferred model
	// selection). Seed the TreeManager from the restored selection before the
	// session becomes visible to callers.
	if restored := ds.Model(); restored != "" && restored != rt.model {
		session.mu.Lock()
		session.syncTreeConfigLocked()
		session.mu.Unlock()
	}
	session.backend = backend
	session.journal = journal
	return session, nil
}
