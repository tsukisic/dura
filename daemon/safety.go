package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
)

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
	SessionDB               string
	JournalDir              string
	Raw                     durable.RawInspection
	AcknowledgedIntents     map[string]bool
	EphemeralMCPBound       bool
	PendingRetry            bool
	LiveToolsCandidates     []ToolCandidate
	CheckLatestWhenIdle     bool
	RequireFingerprintCheck bool
	CandidateBuildErrors    []error
}

// SafetyCheckResult is the deterministic triage verdict from CheckRecoverySafety.
type SafetyCheckResult struct {
	Safe              bool     `json:"safe"`
	Reason            string   `json:"reason,omitempty"`
	Details           string   `json:"details,omitempty"`
	BlockingIntents   []string `json:"blockingIntents,omitempty"`
	FrozenJournalDirs []string `json:"frozenJournalDirs,omitempty"`
	MatchedCandidate  string   `json:"matchedCandidate,omitempty"`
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
	var blocking []string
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
		blocking = append(blocking, tool.IntentID)
	}
	if len(blocking) > 0 {
		slices.Sort(blocking)
		return SafetyCheckResult{
			Safe:            false,
			Reason:          "replay_unsafe_interrupted",
			BlockingIntents: blocking,
			Details:         fmt.Sprintf("unacknowledged ReplayUnsafe intents: %s", strings.Join(blocking, ", ")),
		}
	}

	// 5. Ephemeral host-injected MCP bound to an unfinished or retrying session.
	if in.EphemeralMCPBound && (len(in.Raw.LiveTasks) > 0 || in.PendingRetry) {
		return SafetyCheckResult{
			Safe:    false,
			Reason:  "ephemeral_mcp_bound",
			Details: "session is bound to ephemeral host-injected MCP servers and cannot auto-resume unattended",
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
				Safe:    false,
				Reason:  "tool_catalog_unavailable",
				Details: details,
			}
		}
	} else {
		if needFPCheck {
			var lastErr error
			for _, cand := range in.LiveToolsCandidates {
				if err := verifyCandidateFingerprints(tasksByConv, liveGenByConv, childNeedFP, cand, in.CheckLatestWhenIdle); err == nil {
					return SafetyCheckResult{
						Safe:             true,
						MatchedCandidate: cand.Name,
					}
				} else {
					lastErr = err
				}
			}
			return SafetyCheckResult{
				Safe:    false,
				Reason:  "tool_fingerprint_mismatch",
				Details: fmt.Sprintf("no active/pending tool catalog matched saved fingerprints: %v", lastErr),
			}
		}
		return SafetyCheckResult{
			Safe:             true,
			MatchedCandidate: in.LiveToolsCandidates[0].Name,
		}
	}

	return SafetyCheckResult{Safe: true}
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
