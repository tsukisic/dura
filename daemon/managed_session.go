package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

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
	factory         *StandardSessionFactory
	id              string
	cwd             string
	path            string
	journalDir      string
	provider        agent.Provider
	registry        *provider.Registry
	system          string
	projectTrusted  bool
	ds              *durablesession.Session
	setExecutionFn  func(agent.Provider, string, []agent.Tool) (<-chan struct{}, error)
	treeMgr         *orchestrate.TreeManager
	mcpMgr          *mcpclient.Manager
	mcpTools        []agent.Tool
	openSandboxConn *policy.OpenSandboxConnection
	traceRec        *trace.Recorder
	params          SessionOpenParams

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
	if err := s.ds.Fork(ctx, entryID); err != nil {
		return err
	}
	s.mu.Lock()
	s.syncTreeConfigLocked()
	s.mu.Unlock()
	return nil
}
func (s *standardManagedSession) ForkFrom(ctx context.Context, expectedHead, entryID string) error {
	if err := s.ds.ForkFrom(ctx, expectedHead, entryID); err != nil {
		return err
	}
	s.mu.Lock()
	s.syncTreeConfigLocked()
	s.mu.Unlock()
	return nil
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
	cand, err := s.factory.buildCandidate(ctx, s.params, nextPol, policy.ApprovalMode(s.ApprovalMode()), s.openSandboxConn, s.treeMgr, s.mcpTools, true)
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
