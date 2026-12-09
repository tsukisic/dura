package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/orchestrate"
)

// ToolCandidate pairs a named configuration slot ("active" or "pending") with
// its live tool catalog for recovered tool fingerprint matching.
type ToolCandidate struct {
	Name  string
	Tools []agent.Tool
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
	IsChild                 bool
	ChildRecord             *orchestrate.SubagentRecord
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

// CheckRecoverySafety performs single-lock crash triage on a locked session (or
// subagent child) using only its read-only RawInspection and filesystem markers.
// It NEVER mutates SQLite and NEVER creates journal directories.
func CheckRecoverySafety(ctx context.Context, in SafetyCheckInput) SafetyCheckResult {
	// 1. Frozen journal marker check.
	if jDir := strings.TrimSpace(in.JournalDir); jDir != "" {
		if data, err := os.ReadFile(filepath.Join(jDir, "frozen")); err == nil {
			reason := "journal_frozen"
			if in.IsChild {
				reason = "child_journal_frozen"
			}
			return SafetyCheckResult{
				Safe:              false,
				Reason:            reason,
				Details:           strings.TrimSpace(string(data)),
				FrozenJournalDirs: []string{jDir},
			}
		}
	}

	// 2. Child 3-state check (Window-1 first dispatch vs missing/corrupted child DB).
	if in.IsChild && in.ChildRecord != nil {
		rec := in.ChildRecord
		if !in.Raw.Exists {
			if rec.Mode == "readonly" || rec.Mode == "explorer" {
				if rec.LastTurn == 0 && rec.ActiveTurn <= 1 {
					return SafetyCheckResult{Safe: true}
				}
				return SafetyCheckResult{
					Safe:    false,
					Reason:  "child_db_missing",
					Details: fmt.Sprintf("readonly subagent %s db missing at lastTurn=%d activeTurn=%d", rec.ID, rec.LastTurn, rec.ActiveTurn),
				}
			}
			// Writable subagent (host / sandbox): only allowed if first dispatch with no stale artifacts.
			if rec.LastTurn == 0 && rec.ActiveTurn <= 1 && !orchestrate.HasStaleJournalOrFrozenArtifacts(rec.JournalDir) {
				return SafetyCheckResult{Safe: true}
			}
			return SafetyCheckResult{
				Safe:    false,
				Reason:  "child_db_missing",
				Details: fmt.Sprintf("writable subagent %s db missing at lastTurn=%d activeTurn=%d", rec.ID, rec.LastTurn, rec.ActiveTurn),
			}
		}
	}

	// 3. Missing or uninitialized DB has no tasks/tools to triage.
	if !in.Raw.Exists || in.Raw.Uninitialized {
		return SafetyCheckResult{Safe: true}
	}

	// 4. Faulted / Orphaned durable tasks.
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

	// 5. Unacknowledged ReplayUnsafe intents (status == 'intent' or 'interrupted').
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
		reason := "replay_unsafe_interrupted"
		if in.IsChild {
			reason = "child_unsafe_intent"
		}
		return SafetyCheckResult{
			Safe:            false,
			Reason:          reason,
			BlockingIntents: blocking,
			Details:         fmt.Sprintf("unacknowledged ReplayUnsafe intents: %s", strings.Join(blocking, ", ")),
		}
	}

	// 6. Recursive subagent child check for root sessions.
	if !in.IsChild {
		if subDoc, ok := in.Raw.Document(orchestrate.SubagentsDocument.Key); ok && len(subDoc.Value) > 0 {
			var tree orchestrate.SubagentTreeState
			if err := json.Unmarshal(subDoc.Value, &tree); err == nil && len(tree.Agents) > 0 {
				ids := make([]string, 0, len(tree.Agents))
				for id := range tree.Agents {
					ids = append(ids, id)
				}
				slices.Sort(ids)
				for _, id := range ids {
					rec := tree.Agents[id]
					childJDir := ""
					if rec.Mode != "readonly" && rec.Mode != "explorer" {
						childJDir = rec.JournalDir
					}
					var childRaw durable.RawInspection
					if _, statErr := os.Stat(rec.DBPath); statErr == nil {
						childOwner, lockErr := durable.AcquireOwnership(rec.DBPath)
						if lockErr != nil {
							return SafetyCheckResult{
								Safe:    false,
								Reason:  "child_owner_locked",
								Details: fmt.Sprintf("subagent %s lock unavailable: %v", rec.ID, lockErr),
							}
						}
						var inspErr error
						childRaw, inspErr = childOwner.InspectRaw(ctx)
						_ = childOwner.Close()
						if inspErr != nil {
							return SafetyCheckResult{
								Safe:    false,
								Reason:  "child_inspect_failed",
								Details: fmt.Sprintf("subagent %s inspect failed: %v", rec.ID, inspErr),
							}
						}
					} else if !errors.Is(statErr, os.ErrNotExist) {
						return SafetyCheckResult{
							Safe:    false,
							Reason:  "child_stat_failed",
							Details: statErr.Error(),
						}
					}
					childVerdict := CheckRecoverySafety(ctx, SafetyCheckInput{
						SessionDB:           rec.DBPath,
						JournalDir:          childJDir,
						Raw:                 childRaw,
						AcknowledgedIntents: in.AcknowledgedIntents,
						IsChild:             true,
						ChildRecord:         &rec,
					})
					if !childVerdict.Safe {
						return childVerdict
					}
				}
			}
		}
	}

	// 7. Ephemeral host-injected MCP bound to an unfinished or retrying session.
	if !in.IsChild && in.EphemeralMCPBound && (len(in.Raw.LiveTasks) > 0 || in.PendingRetry) {
		return SafetyCheckResult{
			Safe:    false,
			Reason:  "ephemeral_mcp_bound",
			Details: "session is bound to ephemeral host-injected MCP servers and cannot auto-resume unattended",
		}
	}

	// 8. Recovered tool fingerprint verification against active (and optional pending) candidates.
	hasLiveGen := false
	for _, t := range in.Raw.LiveTasks {
		if t.Kind == "dura.conversation.generate" {
			hasLiveGen = true
			break
		}
	}
	needFPCheck := hasLiveGen || in.CheckLatestWhenIdle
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
				if err := durablesession.VerifyRecoveredToolFingerprints(in.Raw.Tasks, cand.Tools, in.CheckLatestWhenIdle); err == nil {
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

// NewChildPreOpenGuard builds the orchestrate.TreeConfig.ChildPreOpenGuard
// callback sharing the exact same CheckRecoverySafety contract as the root supervisor.
func NewChildPreOpenGuard(ackIntents map[string]bool) func(ctx context.Context, rec orchestrate.SubagentRecord, raw durable.RawInspection) error {
	return func(ctx context.Context, rec orchestrate.SubagentRecord, raw durable.RawInspection) error {
		jDir := ""
		if rec.Mode != "readonly" && rec.Mode != "explorer" {
			jDir = rec.JournalDir
		}
		verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB:           rec.DBPath,
			JournalDir:          jDir,
			Raw:                 raw,
			AcknowledgedIntents: ackIntents,
			IsChild:             true,
			ChildRecord:         &rec,
		})
		return verdict.Err()
	}
}
