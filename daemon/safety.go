package daemon

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
)

// InterruptedRecoveryPolicy controls how recovery handles unacknowledged
// ReplayUnsafe tool intents that are not covered by the default sandbox allowlist.
type InterruptedRecoveryPolicy string

const (
	InterruptedPolicyFailClosed   InterruptedRecoveryPolicy = "fail-closed"
	InterruptedPolicyAutoContinue InterruptedRecoveryPolicy = "auto-continue"

	maxArgumentsPreviewBytes = 256
	maxDetailCommandBytes    = 80
)

// ParseInterruptedRecoveryPolicy validates and normalizes an interrupted tool
// recovery policy. Empty input defaults to InterruptedPolicyFailClosed.
func ParseInterruptedRecoveryPolicy(raw string) (InterruptedRecoveryPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(InterruptedPolicyFailClosed):
		return InterruptedPolicyFailClosed, nil
	case string(InterruptedPolicyAutoContinue):
		return InterruptedPolicyAutoContinue, nil
	default:
		return "", fmt.Errorf("unknown interrupted recovery policy %q (use %s or %s)", raw, InterruptedPolicyFailClosed, InterruptedPolicyAutoContinue)
	}
}

// InterruptedToolSummary describes an unacknowledged ReplayUnsafe tool record
// observed during crash recovery triage.
type InterruptedToolSummary struct {
	IntentID         string `json:"intentId"`
	ConversationID   string `json:"conversationId,omitempty"`
	ToolName         string `json:"toolName"`
	Command          string `json:"command,omitempty"`
	ArgumentsPreview string `json:"argumentsPreview,omitempty"`
	PartialOutput    string `json:"partialOutput,omitempty"`
	Status           string `json:"status"`
	AutoContinueKind string `json:"autoContinueKind,omitempty"` // "", "policy", "opensandbox", "read_only_bash"
}

// ToolCandidate pairs a named configuration slot ("active" or "pending") with
// its live tool catalog for recovered tool fingerprint matching.
type ToolCandidate struct {
	Name       string
	Tools      []agent.Tool
	ChildTools map[string][]agent.Tool
}

// SafetyCheckInput carries all read-only evidence needed for single-lock crash
// recovery triage without mutating any SQLite database.
type SafetyCheckInput struct {
	SessionDB                string
	JournalDir               string
	Raw                      durable.RawInspection
	AcknowledgedIntents      map[string]bool
	EphemeralMCPBound        bool
	PendingRetry             bool
	LiveToolsCandidates      []ToolCandidate
	CheckLatestWhenIdle      bool
	RequireFingerprintCheck  bool
	CandidateBuildErrors     []error
	InterruptedPolicy        InterruptedRecoveryPolicy
	ConversationSandboxModes map[string]policy.SandboxMode
}

// SafetyCheckResult is the deterministic triage verdict from CheckRecoverySafety.
type SafetyCheckResult struct {
	Safe               bool                     `json:"safe"`
	Reason             string                   `json:"reason,omitempty"`
	Details            string                   `json:"details,omitempty"`
	BlockingIntents    []string                 `json:"blockingIntents,omitempty"`
	InterruptedTools   []InterruptedToolSummary `json:"interruptedTools,omitempty"`
	AutoContinuedTools []InterruptedToolSummary `json:"autoContinuedTools,omitempty"`
	FrozenJournalDirs  []string                 `json:"frozenJournalDirs,omitempty"`
	MatchedCandidate   string                   `json:"matchedCandidate,omitempty"`
}

func (r SafetyCheckResult) Err() error {
	if r.Safe {
		return nil
	}
	if r.Details != "" {
		return fmt.Errorf("recovery safety check failed (%s): %s", r.Reason, r.Details)
	}
	return fmt.Errorf("recovery safety check failed (%s)", r.Reason)
}

// CheckRecoverySafety performs single-lock crash triage on a locked session
// using only its read-only RawInspection and filesystem markers.
// It NEVER mutates SQLite and NEVER creates journal directories.
func CheckRecoverySafety(_ context.Context, in SafetyCheckInput) SafetyCheckResult {
	// 1. Frozen journal marker check.
	if jDir := strings.TrimSpace(in.JournalDir); jDir != "" {
		if data, err := os.ReadFile(filepath.Join(jDir, "frozen")); err == nil {
			return SafetyCheckResult{
				Safe:              false,
				Reason:            "journal_frozen",
				Details:           strings.TrimSpace(string(data)),
				FrozenJournalDirs: []string{jDir},
			}
		}
	}

	// 2. Missing or uninitialized DB has no tasks/tools to triage.
	if !in.Raw.Exists || in.Raw.Uninitialized {
		return SafetyCheckResult{Safe: true}
	}

	// 3. Faulted / Orphaned durable tasks (covers both root and same-DB subagent conversations).
	for _, t := range in.Raw.Tasks {
		if t.Status == durable.Faulted {
			return SafetyCheckResult{
				Safe:    false,
				Reason:  "task_faulted",
				Details: fmt.Sprintf("task %d (%s) faulted: %s", t.ID, t.Kind, t.Error),
			}
		}
		if t.Status == durable.Orphaned {
			return SafetyCheckResult{
				Safe:    false,
				Reason:  "task_orphaned",
				Details: fmt.Sprintf("task %d (%s) orphaned: %s", t.ID, t.Kind, t.Error),
			}
		}
	}

	// 4. Unacknowledged ReplayUnsafe intents (status == 'intent' or 'interrupted').
	var (
		blocking      []string
		interrupted   []InterruptedToolSummary
		autoContinued []InterruptedToolSummary
	)
	for _, tool := range in.Raw.Tools {
		if tool.ReplayPolicy != durable.ReplayUnsafe {
			continue
		}
		if tool.Status != durable.ToolIntentStatus && tool.Status != durable.ToolInterrupted {
			continue
		}
		if in.AcknowledgedIntents != nil && in.AcknowledgedIntents[tool.IntentID] {
			continue
		}
		if kind := classifyReplayUnsafeAutoContinue(tool, in); kind != "" {
			autoContinued = append(autoContinued, summarizeInterruptedTool(tool, kind))
			continue
		}
		blocking = append(blocking, tool.IntentID)
		interrupted = append(interrupted, summarizeInterruptedTool(tool, ""))
	}
	sortInterruptedToolSummaries(autoContinued)
	if len(blocking) > 0 {
		slices.Sort(blocking)
		sortInterruptedToolSummaries(interrupted)
		return SafetyCheckResult{
			Safe:               false,
			Reason:             "replay_unsafe_interrupted",
			BlockingIntents:    blocking,
			InterruptedTools:   interrupted,
			AutoContinuedTools: autoContinued,
			Details:            formatBlockedInterruptedDetails(interrupted),
		}
	}

	// 5. Ephemeral host-injected MCP bound to an unfinished or retrying session.
	if in.EphemeralMCPBound && (len(in.Raw.LiveTasks) > 0 || in.PendingRetry) {
		return SafetyCheckResult{
			Safe:               false,
			Reason:             "ephemeral_mcp_bound",
			Details:            "session is bound to ephemeral host-injected MCP servers and cannot auto-resume unattended",
			AutoContinuedTools: autoContinued,
		}
	}

	// 6. Recovered tool fingerprint verification grouped by conversation_id against
	// active (and optional pending) candidates using the single RawInspection.
	tasksByConv := make(map[string][]durable.Task)
	for _, t := range in.Raw.Tasks {
		cid := t.ConversationID
		if cid == "" {
			cid = durable.RootConversationID
		}
		tasksByConv[cid] = append(tasksByConv[cid], t)
	}
	liveGenByConv := make(map[string]bool)
	for _, t := range in.Raw.LiveTasks {
		if t.Kind == "dura.conversation.generate" {
			cid := t.ConversationID
			if cid == "" {
				cid = durable.RootConversationID
			}
			liveGenByConv[cid] = true
		}
	}
	childNeedFP := childConversationsNeedingFingerprint(in.Raw)
	needFPCheck := len(liveGenByConv) > 0 || len(childNeedFP) > 0 || in.CheckLatestWhenIdle
	if len(in.LiveToolsCandidates) == 0 {
		if in.RequireFingerprintCheck && needFPCheck {
			details := "no candidate tool catalog available for fingerprint verification"
			if joined := errors.Join(in.CandidateBuildErrors...); joined != nil {
				details = fmt.Sprintf("failed to build candidate tool catalog: %v", joined)
			}
			return SafetyCheckResult{
				Safe:               false,
				Reason:             "tool_catalog_unavailable",
				Details:            details,
				AutoContinuedTools: autoContinued,
			}
		}
	} else {
		if needFPCheck {
			var lastErr error
			for _, cand := range in.LiveToolsCandidates {
				if err := verifyCandidateFingerprints(tasksByConv, liveGenByConv, childNeedFP, cand, in.CheckLatestWhenIdle); err == nil {
					return SafetyCheckResult{
						Safe:               true,
						MatchedCandidate:   cand.Name,
						AutoContinuedTools: autoContinued,
					}
				} else {
					lastErr = err
				}
			}
			return SafetyCheckResult{
				Safe:               false,
				Reason:             "tool_fingerprint_mismatch",
				Details:            fmt.Sprintf("no active/pending tool catalog matched saved fingerprints: %v", lastErr),
				AutoContinuedTools: autoContinued,
			}
		}
		return SafetyCheckResult{
			Safe:               true,
			MatchedCandidate:   in.LiveToolsCandidates[0].Name,
			AutoContinuedTools: autoContinued,
		}
	}

	return SafetyCheckResult{
		Safe:               true,
		AutoContinuedTools: autoContinued,
	}
}

func classifyReplayUnsafeAutoContinue(tool durable.RawToolRecord, in SafetyCheckInput) string {
	if in.InterruptedPolicy == InterruptedPolicyAutoContinue {
		return "policy"
	}
	if tool.Name == policy.OpenSandboxToolName {
		return "opensandbox"
	}
	// Only in-flight intents (status == 'intent') qualify for read_only_bash:
	// a previously settled ToolInterrupted record could originate from an
	// earlier turn before a mode switch to read-only.
	if tool.Name == "bash" && tool.Status == durable.ToolIntentStatus && len(in.ConversationSandboxModes) > 0 {
		convID := tool.ConversationID
		if convID == "" {
			convID = durable.RootConversationID
		}
		if in.ConversationSandboxModes[convID] == policy.SandboxReadOnly {
			return "read_only_bash"
		}
	}
	return ""
}

func hasReadOnlyBashAutoContinue(tools []InterruptedToolSummary) bool {
	for _, t := range tools {
		if t.AutoContinueKind == "read_only_bash" {
			return true
		}
	}
	return false
}

func mergeAcknowledgedIntents(base map[string]bool, tools []InterruptedToolSummary) map[string]bool {
	out := make(map[string]bool, len(base)+len(tools))
	for id, ok := range base {
		if ok {
			out[id] = true
		}
	}
	for _, t := range tools {
		if t.IntentID != "" {
			out[t.IntentID] = true
		}
	}
	return out
}

// buildConversationSandboxModes computes per-conversation effective sandbox
// modes only when they can be proven from settled run metadata and persisted
// subagent records. Any unsettled pending mode switch, missing/invalid root
// policy, network-enabled read-only policy, or corrupt subagent metadata
// returns nil (fail-closed).
func buildConversationSandboxModes(run SupervisedRun, raw durable.RawInspection) map[string]policy.SandboxMode {
	if hasPendingPolicySwitch(run) {
		return nil
	}

	var (
		execMode    policy.SandboxMode
		hasExecMode bool
		snap        policy.EffectivePolicy
		hasSnapMode bool
	)
	if rawExec := strings.TrimSpace(run.ActiveExecMode); rawExec != "" {
		parsed, err := policy.DecodeStoredMode(rawExec)
		if err != nil {
			return nil
		}
		execMode = parsed
		hasExecMode = true
	}
	if rawPol := strings.TrimSpace(run.ActivePolicyJSON); rawPol != "" {
		parsedSnap, err := policy.UnmarshalSnapshot(rawPol)
		if err != nil {
			return nil
		}
		snap = parsedSnap
		hasSnapMode = true
	}
	if !hasExecMode && !hasSnapMode {
		return nil
	}
	if hasExecMode && hasSnapMode && execMode != snap.SandboxMode {
		return nil
	}
	rootMode := execMode
	if hasSnapMode {
		rootMode = snap.SandboxMode
	}
	if rootMode == policy.SandboxReadOnly && hasSnapMode && snap.NetworkAccess {
		return nil
	}
	if rawSB := strings.TrimSpace(run.ActiveSandboxPolicyJSON); rawSB != "" {
		var sb codingtools.SandboxPolicy
		if err := json.Unmarshal([]byte(rawSB), &sb); err != nil {
			return nil
		}
		if rootMode == policy.SandboxReadOnly && (!sb.ReadOnly || sb.AllowNetwork || len(sb.WritableRoots) > 0) {
			return nil
		}
	}

	modes := map[string]policy.SandboxMode{
		durable.RootConversationID: rootMode,
	}

	records, err := orchestrate.DecodeSubagentRecords(raw.Documents)
	if err != nil {
		return nil
	}
	for subID, rec := range records {
		if subID == "" || subID == durable.RootConversationID {
			continue
		}
		subMode, ok := provenSubagentSandboxMode(subID, rec, records, rootMode)
		if !ok {
			continue
		}
		modes[subID] = subMode
	}
	return modes
}

func provenSubagentSandboxMode(
	subID string,
	rec orchestrate.SubagentRecord,
	records map[string]orchestrate.SubagentRecord,
	rootMode policy.SandboxMode,
) (policy.SandboxMode, bool) {
	subMode, err := policy.ParseSandboxMode(rec.Sandbox)
	if err != nil {
		return "", false
	}
	if policy.SandboxModeRank(subMode) > policy.SandboxModeRank(rootMode) {
		return "", false
	}
	if subMode == policy.SandboxReadOnly && rec.Network {
		return "", false
	}
	// Walk ancestry to confirm every parent record is present, acyclic, and
	// at least as permissive as its child (preventing spoofed/corrupt trees).
	childMode := subMode
	parentID := rec.ParentID
	visited := map[string]bool{subID: true}
	for parentID != "" {
		if visited[parentID] {
			return "", false
		}
		visited[parentID] = true
		parentRec, ok := records[parentID]
		if !ok {
			return "", false
		}
		parentMode, err := policy.ParseSandboxMode(parentRec.Sandbox)
		if err != nil {
			return "", false
		}
		if policy.SandboxModeRank(childMode) > policy.SandboxModeRank(parentMode) ||
			policy.SandboxModeRank(parentMode) > policy.SandboxModeRank(rootMode) {
			return "", false
		}
		if parentMode == policy.SandboxReadOnly && parentRec.Network {
			return "", false
		}
		childMode = parentMode
		parentID = parentRec.ParentID
	}
	return subMode, true
}

func summarizeInterruptedTool(tool durable.RawToolRecord, autoContinueKind string) InterruptedToolSummary {
	command, preview := extractToolCommandAndPreview(tool.Arguments)
	return InterruptedToolSummary{
		IntentID:         tool.IntentID,
		ConversationID:   tool.ConversationID,
		ToolName:         tool.Name,
		Command:          command,
		ArgumentsPreview: preview,
		PartialOutput:    tool.PartialOutput,
		Status:           string(tool.Status),
		AutoContinueKind: autoContinueKind,
	}
}

func extractToolCommandAndPreview(raw json.RawMessage) (command, preview string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", ""
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err == nil {
		if rawCmd, ok := fields["command"]; ok {
			var cmd string
			if err := json.Unmarshal(rawCmd, &cmd); err == nil {
				command = cmd
			}
		}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, trimmed); err == nil {
		preview = truncateUTF8(compact.String(), maxArgumentsPreviewBytes)
	} else {
		preview = truncateUTF8(string(trimmed), maxArgumentsPreviewBytes)
	}
	return command, preview
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	const ellipsis = "..."
	if maxBytes <= len(ellipsis) {
		return ellipsis[:maxBytes]
	}
	limit := maxBytes - len(ellipsis)
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + ellipsis
}

func sortInterruptedToolSummaries(items []InterruptedToolSummary) {
	slices.SortFunc(items, func(a, b InterruptedToolSummary) int {
		if c := cmp.Compare(a.IntentID, b.IntentID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ConversationID, b.ConversationID); c != 0 {
			return c
		}
		return cmp.Compare(a.ToolName, b.ToolName)
	})
}

func formatBlockedInterruptedDetails(items []InterruptedToolSummary) string {
	parts := make([]string, 0, len(items))
	for _, s := range items {
		var meta []string
		if s.ToolName != "" {
			meta = append(meta, s.ToolName)
		}
		if s.Command != "" {
			meta = append(meta, fmt.Sprintf("cmd=%q", truncateUTF8(s.Command, maxDetailCommandBytes)))
		} else if s.ArgumentsPreview != "" {
			meta = append(meta, fmt.Sprintf("args=%s", truncateUTF8(s.ArgumentsPreview, maxDetailCommandBytes)))
		}
		if s.PartialOutput != "" {
			meta = append(meta, fmt.Sprintf("partial=%dB", len(s.PartialOutput)))
		}
		if len(meta) > 0 {
			parts = append(parts, fmt.Sprintf("%s (%s)", s.IntentID, strings.Join(meta, ", ")))
		} else {
			parts = append(parts, s.IntentID)
		}
	}
	return fmt.Sprintf("unacknowledged ReplayUnsafe intents: %s", strings.Join(parts, "; "))
}

func childConversationsNeedingFingerprint(raw durable.RawInspection) []string {
	need := make(map[string]bool)
	for _, t := range raw.LiveTasks {
		if t.Kind == "dura.conversation.generate" && t.ConversationID != "" && t.ConversationID != durable.RootConversationID {
			need[t.ConversationID] = true
		}
	}
	for _, tool := range raw.Tools {
		// Interrupted tools already carry a terminal receipt; their replay risk is
		// handled by the ReplayUnsafe acknowledgement check, not by rebuilding a
		// (possibly deleted) child workspace's tool catalog.
		if tool.Status == durable.ToolIntentStatus &&
			tool.ConversationID != "" && tool.ConversationID != durable.RootConversationID {
			need[tool.ConversationID] = true
		}
	}
	if len(need) == 0 {
		return nil
	}
	out := make([]string, 0, len(need))
	for cid := range need {
		out = append(out, cid)
	}
	slices.Sort(out)
	return out
}

func verifyCandidateFingerprints(
	tasksByConv map[string][]durable.Task,
	liveGenByConv map[string]bool,
	childNeedFP []string,
	cand ToolCandidate,
	checkLatestWhenIdle bool,
) error {
	if rootTasks := tasksByConv[durable.RootConversationID]; len(rootTasks) > 0 && (liveGenByConv[durable.RootConversationID] || checkLatestWhenIdle) {
		if err := durablesession.VerifyConversationToolFingerprints(rootTasks, durable.RootConversationID, cand.Tools, checkLatestWhenIdle); err != nil {
			return err
		}
	}
	for _, cid := range childNeedFP {
		childCatalog, ok := cand.ChildTools[cid]
		if !ok {
			return fmt.Errorf("missing tool catalog for subagent conversation %q", cid)
		}
		if err := durablesession.VerifyConversationToolFingerprints(tasksByConv[cid], cid, childCatalog, !liveGenByConv[cid]); err != nil {
			return err
		}
	}
	return nil
}
