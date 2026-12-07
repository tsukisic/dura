package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

// ReservedSubagentToolNames lists the 5 built-in durable tree subagent tool names.
func ReservedSubagentToolNames() []string {
	return []string{
		"spawn_subagent",
		"send_subagent",
		"wait_subagents",
		"inspect_subagent",
		"cancel_subagent",
	}
}

func (m *TreeManager) toolsForCaller(scope callerScope) []agent.Tool {
	return []agent.Tool{
		m.spawnTool(scope),
		m.sendTool(scope),
		m.waitTool(scope),
		m.inspectTool(scope),
		m.cancelTool(scope),
	}
}

type waitParkCheckpoint struct {
	Policy    string       `json:"policy"`
	Targets   []WaitTarget `json:"targets"`
	SignalKey string       `json:"signalKey,omitempty"`
}

type subagentOutcomeItem struct {
	SubagentID   string         `json:"subagent_id"`
	TaskID       durable.TaskID `json:"task_id,omitempty"`
	Turn         int            `json:"turn"`
	Status       string         `json:"status"`
	Summary      string         `json:"summary,omitempty"`
	Error        string         `json:"error,omitempty"`
	PendingIDs   []string       `json:"pending_ids,omitempty"`
}

func jsonToolResult(v any) (durabletool.ToolExecution, error) {
	encoded, err := json.Marshal(v)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return durabletool.ToolExecution{
		Result: &durabletool.ToolResult{
			Output:           []agent.Block{{Type: "text", Text: string(encoded)}},
			StructuredOutput: encoded,
		},
	}, nil
}

func poolModeCeiling(pool *Pool) codingtools.Mode {
	if pool == nil {
		return codingtools.ModeExecute
	}
	return pool.allowedMode
}

func isWritableSubagentMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "host", "sandbox", "worker":
		return true
	default:
		return false
	}
}

func isReadOnlySubagentMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "readonly", "explorer", "read-only":
		return true
	default:
		return false
	}
}

func effectiveParentSandboxMode(cfg TreeConfig) string {
	switch strings.ToLower(strings.TrimSpace(cfg.ParentSandboxMode)) {
	case "read-only", "readonly":
		return "read-only"
	case "workspace-write":
		return "workspace-write"
	case "danger-full-access":
		return "danger-full-access"
	}
	switch strings.ToLower(strings.TrimSpace(cfg.ParentMode)) {
	case "readonly", "read-only", "ro":
		return "read-only"
	case "sandbox", "container", "workspace-write":
		return "workspace-write"
	default:
		return "danger-full-access"
	}
}

func effectiveParentSandboxBackend(cfg TreeConfig) string {
	switch strings.ToLower(strings.TrimSpace(cfg.ParentSandboxBackend)) {
	case "docker":
		return "docker"
	case "os":
		return "os"
	}
	if strings.EqualFold(strings.TrimSpace(cfg.ParentMode), "container") {
		return "docker"
	}
	return "os"
}

func subagentHasUnsandboxedBash(cfg TreeConfig, mode string) bool {
	if strings.ToLower(strings.TrimSpace(mode)) != "worker" {
		return false
	}
	if effectiveParentSandboxMode(cfg) != "danger-full-access" {
		return false
	}
	if cfg.ParentNoBuiltins {
		return false
	}
	if cfg.ParentAllowedTools != nil && !slices.Contains(cfg.ParentAllowedTools, "bash") {
		return false
	}
	return true
}

func writeLeasePathForSubagent(cfg TreeConfig, mode, childWorkDir string) string {
	if subagentHasUnsandboxedBash(cfg, mode) {
		if root := strings.TrimSpace(cfg.WorkDir); root != "" {
			if canon, err := CanonicalLeasePath(root); err == nil {
				return canon
			}
			return root
		}
	}
	return childWorkDir
}

func subagentModeRank(mode string) int {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "host", "danger-full-access":
		return 2
	case "sandbox", "workspace-write", "worker":
		return 1
	case "readonly", "explorer", "read-only", "container":
		return 0
	default:
		return 0
	}
}

func effectiveWriteCallerMode(callerMode, rootParentMode string) string {
	callerMode = strings.ToLower(strings.TrimSpace(callerMode))
	rootParentMode = strings.ToLower(strings.TrimSpace(rootParentMode))
	if isReadOnlySubagentMode(callerMode) || isReadOnlySubagentMode(rootParentMode) {
		return "readonly"
	}
	if callerMode == "container" || rootParentMode == "container" {
		return "container"
	}
	if subagentModeRank(callerMode) <= subagentModeRank(rootParentMode) {
		return callerMode
	}
	return rootParentMode
}

func checkWriteModeAllowed(callerMode string, poolCeiling codingtools.Mode, targetMode string) error {
	return checkSubagentModeAllowed(callerMode, poolCeiling, targetMode, true)
}

func checkSubagentModeAllowed(callerMode string, poolCeiling codingtools.Mode, targetMode string, allowSandbox bool) error {
	switch targetMode {
	case "readonly", "explorer":
		return nil
	case "worker":
		if isReadOnlySubagentMode(callerMode) {
			return fmt.Errorf("orchestrate: %s parent cannot spawn a worker subagent or resume a writable turn", callerMode)
		}
		if poolCeiling == codingtools.ModeReadOnly {
			return errors.New("orchestrate: pool policy ceiling is readonly; worker subagent denied")
		}
		return nil
	case "sandbox":
		if !allowSandbox {
			return errors.New("orchestrate: sandbox subagent mode is not enabled")
		}
		if isReadOnlySubagentMode(callerMode) || callerMode == "container" {
			return fmt.Errorf("orchestrate: %s parent cannot spawn a sandbox subagent or resume a writable turn", callerMode)
		}
		if poolCeiling == codingtools.ModeReadOnly {
			return errors.New("orchestrate: pool policy ceiling is readonly; sandbox subagent denied")
		}
		return nil
	case "host":
		if callerMode != "host" && callerMode != "danger-full-access" {
			return fmt.Errorf("orchestrate: %s parent cannot spawn a host subagent or resume a writable turn", callerMode)
		}
		if poolCeiling == codingtools.ModeReadOnly {
			return errors.New("orchestrate: pool policy ceiling is readonly; host subagent denied")
		}
		return nil
	default:
		return fmt.Errorf("orchestrate: unsupported subagent mode %q", targetMode)
	}
}

func checkSubagentModeAllowedWithConfig(callerMode string, cfg TreeConfig, targetMode string, allowSandbox, allowV3 bool) error {
	switch targetMode {
	case "explorer":
		if !allowV3 {
			return errors.New("orchestrate: explorer subagent role is not enabled")
		}
		return nil
	case "worker":
		if !allowV3 {
			return errors.New("orchestrate: worker subagent role is not enabled")
		}
		if isReadOnlySubagentMode(callerMode) {
			return fmt.Errorf("orchestrate: %s parent cannot spawn a worker subagent or resume a writable turn", callerMode)
		}
		if effectiveParentSandboxMode(cfg) == "read-only" {
			return errors.New("orchestrate: read-only parent cannot spawn a worker subagent or resume a writable turn")
		}
		if poolModeCeiling(cfg.Pool) == codingtools.ModeReadOnly {
			return errors.New("orchestrate: pool policy ceiling is readonly; worker subagent denied")
		}
		return nil
	default:
		rootParent := cfg.ParentMode
		if cfg.ParentSandboxMode != "" {
			rootParent = cfg.ParentSandboxMode
		}
		return checkSubagentModeAllowed(effectiveWriteCallerMode(callerMode, rootParent), poolModeCeiling(cfg.Pool), targetMode, allowSandbox)
	}
}

func (m *TreeManager) spawnTool(scope callerScope) durabletool.DurableTool {
	cfg := m.config()
	params := json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Optional unique subagent identifier"},
					"prompt": {"type": "string", "description": "Initial task instruction for the subagent"},
					"mode": {"type": "string", "enum": ["readonly", "host"], "description": "Permission mode (default readonly)"},
					"work_dir": {"type": "string", "description": "Working directory inside parent work_dir (default parent work_dir)"},
					"wait": {"type": "boolean", "description": "Wait for the first turn to finish before returning (default false)"}
				},
				"required": ["prompt"]
			}`)
	version := "1/tree/spawn_subagent"
	switch cfg.effectiveSchemaVersion() {
	case 2:
		params = json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Optional unique subagent identifier"},
					"prompt": {"type": "string", "description": "Initial task instruction for the subagent"},
					"mode": {"type": "string", "enum": ["readonly", "sandbox", "host"], "description": "Permission mode (default readonly)"},
					"work_dir": {"type": "string", "description": "Working directory inside parent work_dir (default parent work_dir)"},
					"wait": {"type": "boolean", "description": "Wait for the first turn to finish before returning (default false)"}
				},
				"required": ["prompt"]
			}`)
		version = "2/tree/spawn_subagent"
	case 3:
		params = json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Optional unique subagent identifier"},
					"prompt": {"type": "string", "description": "Initial task instruction for the subagent"},
					"role": {"type": "string", "enum": ["explorer", "worker"], "description": "Subagent role: explorer (default, read-only + search + read-only MCP) or worker (inherits parent sandbox, network, and tools with bash)"},
					"mode": {"type": "string", "enum": ["explorer", "worker", "readonly", "sandbox", "host"], "description": "Optional alias for role (default explorer)"},
					"work_dir": {"type": "string", "description": "Working directory inside parent work_dir (default parent work_dir)"},
					"wait": {"type": "boolean", "description": "Wait for the first turn to finish before returning (default false)"}
				},
				"required": ["prompt"]
			}`)
		version = "3/tree/spawn_subagent"
	}
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "spawn_subagent",
			Description: "Create and launch a persistent isolated subagent session with optional blocking wait.",
			Parameters:  params,
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"subagent_id": {"type": "string"},
				"task_id": {"type": "integer"},
				"turn": {"type": "integer"},
				"status": {"type": "string"},
				"summary": {"type": "string"},
				"error": {"type": "string"}
			},
			"required": ["subagent_id", "turn", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: version,
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execSpawn(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execSpawn(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	host := m.hostForScope(ctx, scope)
	if host == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	callerID, callerDepth, callerMode, callerWorkDir := m.resolveCaller(scope)

	// Waking from a prior ToolPark: read only the pinned TurnAssignment from Checkpoint.
	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		return m.resumeSingleTargetWake(ctx, host, inv, "spawn")
	}

	var args struct {
		ID      string `json:"id"`
		Prompt  string `json:"prompt"`
		Role    string `json:"role"`
		Mode    string `json:"mode"`
		WorkDir string `json:"work_dir"`
		Wait    bool   `json:"wait"`
	}
	if err := json.Unmarshal(inv.Arguments, &args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode spawn_subagent args: %w", err)
	}
	if strings.TrimSpace(args.Prompt) == "" {
		return durabletool.ToolExecution{}, errors.New("orchestrate: spawn_subagent prompt must not be empty")
	}
	cfg := m.config()
	schemaVer := cfg.effectiveSchemaVersion()
	sandboxEnabled := schemaVer >= 2
	v3Enabled := schemaVer >= 3

	roleArg := strings.ToLower(strings.TrimSpace(args.Role))
	modeArg := strings.ToLower(strings.TrimSpace(args.Mode))
	if roleArg != "" && modeArg != "" && roleArg != modeArg {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: conflicting role %q and mode %q", args.Role, args.Mode)
	}
	mode := roleArg
	if mode == "" {
		mode = modeArg
	}
	if mode == "" {
		if v3Enabled {
			mode = "explorer"
		} else {
			mode = "readonly"
		}
	}
	switch mode {
	case "readonly", "host", "sandbox", "explorer", "worker":
	default:
		if v3Enabled {
			return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: invalid subagent role/mode %q (use explorer or worker)", mode)
		}
		if sandboxEnabled {
			return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: invalid subagent mode %q (use readonly, sandbox, or host)", args.Mode)
		}
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: invalid subagent mode %q (use readonly or host)", args.Mode)
	}

	if callerDepth+1 > cfg.MaxDepth {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: subagent depth %d exceeds maxDepth %d", callerDepth+1, cfg.MaxDepth)
	}
	if err := checkSubagentModeAllowedWithConfig(callerMode, cfg, mode, sandboxEnabled, v3Enabled); err != nil {
		return durabletool.ToolExecution{}, err
	}

	if args.ID != "" {
		if err := validateSubagentID(args.ID); err != nil {
			return durabletool.ToolExecution{}, err
		}
	}

	workDir, err := validateChildWorkDir(callerWorkDir, args.WorkDir)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}

	opKey := subagentOpKey(callerID, inv.TaskID)
	traceID := agent.IdentityFromContext(ctx).TraceID
	if traceID == "" {
		traceID = host.TraceID()
	}

	var (
		assign   TurnAssignment
		admitted bool
		matKeys  []string
	)
	unlockLeases := m.lockHostLeases(host)
	txErr := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		matKeys = nil
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if existing, ok := state.OpDedup[opKey]; ok {
			assign = existing
			return nil
		}
		if callerID != "" {
			if parentRec, ok := state.Agents[callerID]; ok && parentRec.Cancelled {
				return fmt.Errorf("orchestrate: parent subagent %q is canceled", callerID)
			}
		}
		id := args.ID
		if id == "" {
			for {
				state.NextSeq++
				candidate := fmt.Sprintf("sub-%d", state.NextSeq)
				if _, exists := state.Agents[candidate]; !exists {
					id = candidate
					break
				}
			}
		} else if _, exists := state.Agents[id]; exists {
			return fmt.Errorf("orchestrate: subagent %q already exists", id)
		}

		dbPath, journalDir, err := m.ensureStoragePaths(host, id)
		if err != nil {
			return err
		}
		if !isWritableSubagentMode(mode) {
			journalDir = ""
		}

		now := host.Now()
		if isWritableSubagentMode(mode) {
			leasePath := writeLeasePathForSubagent(cfg, mode, workDir)
			if err := m.checkMemoryLeaseConflict(host, id, leasePath); err != nil {
				return err
			}
			if err := acquireWriteLeaseLocked(&state, id, id, leasePath, false, now); err != nil {
				return err
			}
			matKeys = m.stageMemoryIntentLeases(host, &state)
		}

		turnKey := subagentTurnKey(id, 1)
		driverID, err := tx.SubmitDriver(durable.Submission{
			Key:        turnKey,
			Kind:       durablesession.SubagentDriverTaskKind,
			Version:    1,
			Background: true,
			Input: driverTaskInput{
				AgentID: id,
				Turn:    1,
				TurnKey: turnKey,
				Prompt:  args.Prompt,
				TraceID: traceID,
			},
		})
		if err != nil {
			return err
		}

		state.Agents[id] = SubagentRecord{
			ID:           id,
			ParentID:     callerID,
			Depth:        callerDepth + 1,
			Mode:         mode,
			WorkDir:      workDir,
			DBPath:       dbPath,
			JournalDir:   journalDir,
			Running:      true,
			Cancelled:    false,
			ActiveTurn:   1,
			ActiveTaskID: driverID,
			ActiveKey:    turnKey,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		assign = TurnAssignment{
			AgentID:      id,
			Turn:         1,
			TurnKey:      turnKey,
			DriverTaskID: driverID,
		}
		state.OpDedup[opKey] = assign
		admitted = true
		return writeTreeStateTx(tx, state)
	})
	if txErr == nil && len(matKeys) > 0 {
		m.deleteMemoryLeases(host, matKeys...)
	}
	unlockLeases()
	if txErr != nil {
		return durabletool.ToolExecution{}, txErr
	}

	if admitted {
		m.recordTrace(trace.Event{
			Kind:          "subagent_spawn",
			TraceID:       traceID,
			AgentID:       assign.AgentID,
			ParentAgentID: parentLabelFor(callerID),
			Phase:         "turn:1",
			Status:        "running",
			Engine:        string(EngineDurable),
		})
	}

	if !args.Wait {
		return jsonToolResult(subagentOutcomeItem{
			SubagentID: assign.AgentID,
			TaskID:     assign.DriverTaskID,
			Turn:       assign.Turn,
			Status:     "running",
		})
	}

	target := WaitTarget{
		AgentID:      assign.AgentID,
		Turn:         assign.Turn,
		DriverTaskID: assign.DriverTaskID,
	}
	return m.parkForSingleTarget(ctx, host, scope, inv, target)
}

func (m *TreeManager) sendTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "send_subagent",
			Description: "Send a follow-up turn prompt to an existing idle, non-canceled subagent.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Target subagent identifier"},
					"prompt": {"type": "string", "description": "Next turn instruction"},
					"wait": {"type": "boolean", "description": "Wait for this turn to complete before returning (default false)"}
				},
				"required": ["id", "prompt"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"subagent_id": {"type": "string"},
				"task_id": {"type": "integer"},
				"turn": {"type": "integer"},
				"status": {"type": "string"},
				"summary": {"type": "string"},
				"error": {"type": "string"}
			},
			"required": ["subagent_id", "turn", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/send_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execSend(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execSend(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	host := m.hostForScope(ctx, scope)
	if host == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	callerID, _, callerMode, _ := m.resolveCaller(scope)
	cfg := m.config()

	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		return m.resumeSingleTargetWake(ctx, host, inv, "send")
	}

	var args struct {
		ID     string `json:"id"`
		Prompt string `json:"prompt"`
		Wait   bool   `json:"wait"`
	}
	if err := json.Unmarshal(inv.Arguments, &args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode send_subagent args: %w", err)
	}
	if strings.TrimSpace(args.ID) == "" || strings.TrimSpace(args.Prompt) == "" {
		return durabletool.ToolExecution{}, errors.New("orchestrate: send_subagent requires id and prompt")
	}

	opKey := subagentOpKey(callerID, inv.TaskID)
	traceID := agent.IdentityFromContext(ctx).TraceID
	if traceID == "" {
		traceID = host.TraceID()
	}

	var (
		assign   TurnAssignment
		admitted bool
		matKeys  []string
	)
	unlockLeases := m.lockHostLeases(host)
	txErr := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		matKeys = nil
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if existing, ok := state.OpDedup[opKey]; ok {
			assign = existing
			return nil
		}
		rec, ok := state.Agents[args.ID]
		if !ok {
			return fmt.Errorf("orchestrate: subagent %q not found", args.ID)
		}
		if rec.ParentID != callerID {
			return fmt.Errorf("orchestrate: subagent %q is not a direct child of caller", args.ID)
		}
		if rec.Cancelled {
			return fmt.Errorf("orchestrate: subagent %q is canceled", args.ID)
		}
		if rec.Running {
			return fmt.Errorf("orchestrate: subagent %q is already running turn %d", args.ID, rec.ActiveTurn)
		}
		if err := checkSubagentModeAllowedWithConfig(callerMode, cfg, rec.Mode, true, true); err != nil {
			return err
		}

		now := host.Now()
		if isWritableSubagentMode(rec.Mode) {
			leasePath := writeLeasePathForSubagent(cfg, rec.Mode, rec.WorkDir)
			if err := m.checkMemoryLeaseConflict(host, rec.ID, leasePath); err != nil {
				return err
			}
			if err := acquireWriteLeaseLocked(&state, rec.ID, rec.ID, leasePath, false, now); err != nil {
				return err
			}
			matKeys = m.stageMemoryIntentLeases(host, &state)
		}

		nextTurn := max(rec.LastTurn, rec.ActiveTurn) + 1
		turnKey := subagentTurnKey(rec.ID, nextTurn)
		driverID, err := tx.SubmitDriver(durable.Submission{
			Key:        turnKey,
			Kind:       durablesession.SubagentDriverTaskKind,
			Version:    1,
			Background: true,
			Input: driverTaskInput{
				AgentID: rec.ID,
				Turn:    nextTurn,
				TurnKey: turnKey,
				Prompt:  args.Prompt,
				TraceID: traceID,
			},
		})
		if err != nil {
			return err
		}

		rec.Running = true
		rec.ActiveTurn = nextTurn
		rec.ActiveTaskID = driverID
		rec.ActiveKey = turnKey
		rec.UpdatedAt = now
		state.Agents[rec.ID] = rec

		assign = TurnAssignment{
			AgentID:      rec.ID,
			Turn:         nextTurn,
			TurnKey:      turnKey,
			DriverTaskID: driverID,
		}
		state.OpDedup[opKey] = assign
		admitted = true
		return writeTreeStateTx(tx, state)
	})
	if txErr == nil && len(matKeys) > 0 {
		m.deleteMemoryLeases(host, matKeys...)
	}
	unlockLeases()
	if txErr != nil {
		return durabletool.ToolExecution{}, txErr
	}

	if admitted {
		m.recordTrace(trace.Event{
			Kind:          "subagent_send",
			TraceID:       traceID,
			AgentID:       assign.AgentID,
			ParentAgentID: parentLabelFor(callerID),
			Phase:         fmt.Sprintf("turn:%d", assign.Turn),
			Status:        "running",
			Engine:        string(EngineDurable),
		})
	}

	if !args.Wait {
		return jsonToolResult(subagentOutcomeItem{
			SubagentID: assign.AgentID,
			TaskID:     assign.DriverTaskID,
			Turn:       assign.Turn,
			Status:     "running",
		})
	}

	target := WaitTarget{
		AgentID:      assign.AgentID,
		Turn:         assign.Turn,
		DriverTaskID: assign.DriverTaskID,
	}
	return m.parkForSingleTarget(ctx, host, scope, inv, target)
}

func (m *TreeManager) waitTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "wait_subagents",
			Description: "Wait for one or more subagents to settle using all_settled (default) or any policy.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"ids": {
						"type": "array",
						"items": {"type": "string"},
						"minItems": 1,
						"description": "Subagent IDs to wait for"
					},
					"policy": {
						"type": "string",
						"enum": ["all_settled", "any"],
						"description": "Wait policy: all_settled (default) or any"
					}
				},
				"required": ["ids"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"policy": {"type": "string"},
				"results": {
					"type": "array",
					"items": {
						"type": "object",
						"properties": {
							"subagent_id": {"type": "string"},
							"task_id": {"type": "integer"},
							"turn": {"type": "integer"},
							"status": {"type": "string"},
							"summary": {"type": "string"},
							"error": {"type": "string"}
						},
						"required": ["subagent_id", "turn", "status"]
					}
				},
				"pending_ids": {
					"type": "array",
					"items": {"type": "string"}
				}
			},
			"required": ["policy", "results"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/wait_subagents",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execWait(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execWait(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	host := m.hostForScope(ctx, scope)
	if host == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	callerID, callerDepth, _, _ := m.resolveCaller(scope)

	// Waking from prior park: resolve pinned targets from Checkpoint.
	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		var cp waitParkCheckpoint
		if err := json.Unmarshal(inv.Checkpoint, &cp); err != nil {
			return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode wait checkpoint: %w", err)
		}
		return m.buildWaitOutput(ctx, host, cp.Policy, cp.Targets)
	}

	var args struct {
		IDs    []string `json:"ids"`
		Policy string   `json:"policy"`
	}
	if err := json.Unmarshal(inv.Arguments, &args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode wait_subagents args: %w", err)
	}
	if len(args.IDs) == 0 {
		return durabletool.ToolExecution{}, errors.New("orchestrate: wait_subagents requires at least one id")
	}
	policy := strings.ToLower(strings.TrimSpace(args.Policy))
	if policy == "" {
		policy = "all_settled"
	}
	if policy != "all_settled" && policy != "any" {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: unsupported wait policy %q", args.Policy)
	}

	// Deduplicate requested IDs preserving order.
	seen := make(map[string]bool, len(args.IDs))
	ids := make([]string, 0, len(args.IDs))
	for _, id := range args.IDs {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return durabletool.ToolExecution{}, errors.New("orchestrate: wait_subagents ids must not be empty")
	}

	// Pin the target turns from the root DB in one atomic transaction.
	var (
		targets     []WaitTarget
		pendingDeps []durable.TaskID
		settled     int
	)
	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		targets = make([]WaitTarget, 0, len(ids))
		for _, id := range ids {
			rec, ok := state.Agents[id]
			if !ok {
				return fmt.Errorf("orchestrate: subagent %q not found", id)
			}
			if rec.Running && rec.ActiveTaskID != 0 {
				t, err := tx.GetTask(rec.ActiveTaskID)
				if err != nil {
					return err
				}
				if t.Status.Terminal() {
					item := targetResultFromTask(rec, rec.ActiveTurn, t)
					targets = append(targets, WaitTarget{
						AgentID:        id,
						Turn:           rec.ActiveTurn,
						DriverTaskID:   rec.ActiveTaskID,
						AlreadySettled: true,
						Status:         item.Status,
						Summary:        item.Summary,
						Error:          item.Error,
					})
					settled++
				} else {
					targets = append(targets, WaitTarget{
						AgentID:      id,
						Turn:         rec.ActiveTurn,
						DriverTaskID: rec.ActiveTaskID,
					})
					pendingDeps = append(pendingDeps, rec.ActiveTaskID)
				}
			} else {
				status := rec.LastStatus
				if status == "" && rec.Cancelled {
					status = "canceled"
				}
				targets = append(targets, WaitTarget{
					AgentID:        id,
					Turn:           rec.LastTurn,
					AlreadySettled: true,
					Status:         status,
					Summary:        rec.LastSummary,
					Error:          rec.LastError,
				})
				settled++
			}
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}

	m.recordTrace(trace.Event{
		Kind:          "subagent_wait",
		TraceID:       m.traceIDForHost(host, agent.IdentityFromContext(ctx).TraceID),
		AgentID:       strings.Join(ids, ","),
		ParentAgentID: parentLabelFor(callerID),
		Phase:         policy,
		Status:        "waiting",
		Engine:        string(EngineDurable),
	})

	// If already satisfied without blocking, return immediately.
	if isWaitSatisfied(policy, settled, len(targets)) {
		return m.buildWaitOutput(ctx, host, policy, targets)
	}

	cp := waitParkCheckpoint{
		Policy:  policy,
		Targets: targets,
	}
	return m.parkForTargets(ctx, host, callerID, callerDepth, inv.TaskID, cp, pendingDeps)
}

func isWaitSatisfied(policy string, settled, total int) bool {
	if policy == "any" {
		return settled > 0
	}
	return settled == total
}

func durableWaitPolicy(policy string) durable.WaitPolicy {
	if policy == "any" {
		return durable.WaitAny
	}
	return durable.WaitAllSettled
}

func (m *TreeManager) resumeSingleTargetWake(ctx context.Context, host *durablesession.SubagentHost, inv durabletool.ToolInvocation, label string) (durabletool.ToolExecution, error) {
	var cp waitParkCheckpoint
	if err := json.Unmarshal(inv.Checkpoint, &cp); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode %s checkpoint: %w", label, err)
	}
	if len(cp.Targets) != 1 {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: invalid %s checkpoint targets", label)
	}
	item, err := m.readSingleTargetResult(ctx, host, cp.Targets[0])
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return jsonToolResult(item)
}

func (m *TreeManager) parkForTargets(ctx context.Context, host *durablesession.SubagentHost, callerID string, callerDepth int, toolTaskID durable.TaskID, cp waitParkCheckpoint, pendingDeps []durable.TaskID) (durabletool.ToolExecution, error) {
	if callerDepth == 0 {
		rawCP, err := json.Marshal(cp)
		if err != nil {
			return durabletool.ToolExecution{}, err
		}
		return durabletool.ToolExecution{
			Park: &durabletool.ToolPark{
				Checkpoint: rawCP,
				On:         pendingDeps,
				Policy:     durableWaitPolicy(cp.Policy),
			},
		}, nil
	}
	// Nested subagent (depth >= 1): register PendingWaiter in root DB and park on a local signal.
	return m.parkNestedWaiter(ctx, host, callerID, toolTaskID, cp)
}

func (m *TreeManager) parkForSingleTarget(ctx context.Context, host *durablesession.SubagentHost, scope callerScope, inv durabletool.ToolInvocation, target WaitTarget) (durabletool.ToolExecution, error) {
	callerID, callerDepth, _, _ := m.resolveCaller(scope)
	// Fast path: if the driver task is already terminal, return directly.
	if t, err := host.GetDriverTask(ctx, target.DriverTaskID); err == nil && t.Status.Terminal() {
		item, err := m.readSingleTargetResult(ctx, host, target)
		if err != nil {
			return durabletool.ToolExecution{}, err
		}
		return jsonToolResult(item)
	}
	cp := waitParkCheckpoint{
		Policy:  "all_settled",
		Targets: []WaitTarget{target},
	}
	return m.parkForTargets(ctx, host, callerID, callerDepth, inv.TaskID, cp, []durable.TaskID{target.DriverTaskID})
}

func (m *TreeManager) parkNestedWaiter(ctx context.Context, host *durablesession.SubagentHost, callerID string, toolTaskID durable.TaskID, cp waitParkCheckpoint) (durabletool.ToolExecution, error) {
	sigKey := fmt.Sprintf("wait:%s:%d", callerID, toolTaskID)
	waiterKey := fmt.Sprintf("%s:%d:%s", callerID, toolTaskID, sigKey)
	cp.SignalKey = sigKey

	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		parentRec, ok := state.Agents[callerID]
		if !ok {
			return fmt.Errorf("orchestrate: caller subagent %q not found", callerID)
		}
		if _, exists := state.PendingWaiters[waiterKey]; !exists {
			state.PendingWaiters[waiterKey] = PendingWaiter{
				Key:              waiterKey,
				ParentAgentID:    callerID,
				ParentDBPath:     parentRec.DBPath,
				ParentToolTaskID: toolTaskID,
				SignalKey:        sigKey,
				Policy:           cp.Policy,
				Targets:          cp.Targets,
			}
			return writeTreeStateTx(tx, state)
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}

	rawCP, err := json.Marshal(cp)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return durabletool.ToolExecution{
		Park: &durabletool.ToolPark{
			Checkpoint: rawCP,
			Signals:    []string{sigKey},
		},
	}, nil
}

func (m *TreeManager) readSingleTargetResult(ctx context.Context, host *durablesession.SubagentHost, target WaitTarget) (subagentOutcomeItem, error) {
	var item subagentOutcomeItem
	err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		_, items, err := collectWaitTargetsTx(tx, state, []WaitTarget{target}, "all_settled")
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return fmt.Errorf("orchestrate: no result for subagent %q turn %d", target.AgentID, target.Turn)
		}
		item = items[0]
		return nil
	})
	return item, err
}

func (m *TreeManager) buildWaitOutput(ctx context.Context, host *durablesession.SubagentHost, policy string, targets []WaitTarget) (durabletool.ToolExecution, error) {
	var (
		results    []subagentOutcomeItem
		pendingIDs []string
	)
	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		_, items, err := collectWaitTargetsTx(tx, state, targets, policy)
		if err != nil {
			return err
		}
		if policy == "any" {
			for _, it := range items {
				if isTerminalOutcomeStatus(it.Status) {
					results = append(results, it)
				} else {
					pendingIDs = append(pendingIDs, it.SubagentID)
				}
			}
		} else {
			results = items
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}
	out := struct {
		Policy     string                `json:"policy"`
		Results    []subagentOutcomeItem `json:"results"`
		PendingIDs []string              `json:"pending_ids,omitempty"`
	}{
		Policy:     policy,
		Results:    results,
		PendingIDs: pendingIDs,
	}
	if out.Results == nil {
		out.Results = []subagentOutcomeItem{}
	}
	return jsonToolResult(out)
}

func collectWaitTargetsTx(tx durablesession.SubagentTx, state SubagentTreeState, targets []WaitTarget, _ string) (settled int, items []subagentOutcomeItem, err error) {
	items = make([]subagentOutcomeItem, 0, len(targets))
	for _, target := range targets {
		if target.AlreadySettled {
			settled++
			items = append(items, subagentOutcomeItem{
				SubagentID: target.AgentID,
				TaskID:     target.DriverTaskID,
				Turn:       target.Turn,
				Status:     target.Status,
				Summary:    target.Summary,
				Error:      target.Error,
			})
			continue
		}
		rec := state.Agents[target.AgentID]
		if target.DriverTaskID != 0 {
			t, err := tx.GetTask(target.DriverTaskID)
			if err != nil {
				return 0, nil, err
			}
			item := targetResultFromTask(rec, target.Turn, t)
			if isTerminalOutcomeStatus(item.Status) {
				settled++
			}
			items = append(items, item)
			continue
		}
		status := rec.LastStatus
		if status == "" {
			status = "running"
		}
		if isTerminalOutcomeStatus(status) {
			settled++
		}
		items = append(items, subagentOutcomeItem{
			SubagentID: target.AgentID,
			Turn:       target.Turn,
			Status:     status,
			Summary:    rec.LastSummary,
			Error:      rec.LastError,
		})
	}
	return settled, items, nil
}

func targetResultFromTask(rec SubagentRecord, turn int, task durable.Task) subagentOutcomeItem {
	item := subagentOutcomeItem{
		SubagentID: rec.ID,
		TaskID:     task.ID,
		Turn:       turn,
		Status:     "running",
	}
	if !task.Status.Terminal() {
		return item
	}
	if len(task.Result) > 0 && string(task.Result) != "null" {
		var res driverTaskResult
		if err := json.Unmarshal(task.Result, &res); err == nil && res.Status != "" {
			item.Status = res.Status
			item.Summary = res.Summary
			item.Error = res.Error
			if res.AgentID != "" {
				item.SubagentID = res.AgentID
			}
			return item
		}
	}
	switch task.Status {
	case durable.Completed:
		item.Status = "completed"
	case durable.Canceled:
		item.Status = "canceled"
		item.Error = task.Error
	default:
		item.Status = "failed"
		item.Error = task.Error
	}
	if rec.LastTurn == turn && rec.LastSummary != "" {
		item.Summary = rec.LastSummary
	}
	return item
}

func (m *TreeManager) inspectTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "inspect_subagent",
			Description: "Inspect the subagent tree or one subagent using lock-free read-only WAL snapshots.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Optional subagent ID to filter by"}
				}
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"agents": {"type": "array"}
			},
			"required": ["agents"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/inspect_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			var args struct {
				ID string `json:"id"`
			}
			if len(inv.Arguments) > 0 {
				if err := json.Unmarshal(inv.Arguments, &args); err != nil {
					return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode inspect_subagent args: %w", err)
				}
			}
			agents, err := m.inspectHost(ctx, m.hostForScope(ctx, scope), strings.TrimSpace(args.ID))
			if err != nil {
				return durabletool.ToolExecution{}, err
			}
			if agents == nil {
				agents = []AgentInspection{}
			}
			return jsonToolResult(struct {
				Agents []AgentInspection `json:"agents"`
			}{Agents: agents})
		},
	}
}

func (m *TreeManager) cancelTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "cancel_subagent",
			Description: "Cancel a subagent and its entire descendant subtree, closing active sessions and releasing write leases.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Subagent ID to cancel"}
				},
				"required": ["id"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"canceled_ids": {"type": "array", "items": {"type": "string"}},
				"status": {"type": "string"}
			},
			"required": ["canceled_ids", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/cancel_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			var args struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(inv.Arguments, &args); err != nil {
				return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode cancel_subagent args: %w", err)
			}
			if strings.TrimSpace(args.ID) == "" {
				return durabletool.ToolExecution{}, errors.New("orchestrate: cancel_subagent requires id")
			}
			ids, err := m.cancelSubtreeOnHost(ctx, m.hostForScope(ctx, scope), scope.agentID, strings.TrimSpace(args.ID), "canceled by cancel_subagent")
			if err != nil {
				return durabletool.ToolExecution{}, err
			}
			return jsonToolResult(struct {
				CanceledIDs []string `json:"canceled_ids"`
				Status      string   `json:"status"`
			}{
				CanceledIDs: ids,
				Status:      "canceled",
			})
		},
	}
}
