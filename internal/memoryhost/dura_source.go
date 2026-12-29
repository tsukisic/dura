package memoryhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/transcript"
)

func init() {
	memory.RegisterDuraSessionSource(newDuraSessionSource())
}

// duraSessionSourceAdapter implements memory.DuraSessionSource on top of the
// native Dura durable SQLite session packages. Keeping the adapter in
// internal/memoryhost means memory itself only depends on its pure DTOs.
type duraSessionSourceAdapter struct{}

func newDuraSessionSource() memory.DuraSessionSource {
	return duraSessionSourceAdapter{}
}

func translateDuraSchemaError(err error) error {
	if errors.Is(err, durable.ErrUnsupportedSchema) {
		return fmt.Errorf("%w: %w", memory.ErrUnsupportedSessionSchema, err)
	}
	return err
}

func (duraSessionSourceAdapter) ReadMeta(ctx context.Context, path string) (memory.DuraTranscriptMeta, error) {
	meta, err := durablesession.ReadTranscriptMeta(ctx, path)
	if err != nil {
		return memory.DuraTranscriptMeta{}, translateDuraSchemaError(err)
	}
	return memory.DuraTranscriptMeta{
		Uninitialized: meta.Uninitialized,
		SessionID:     meta.SessionID,
		MetadataID:    meta.Metadata.ID,
		SchemaVersion: meta.SchemaVersion,
		WatermarkSeq:  meta.WatermarkSeq,
		HeadEntryID:   meta.HeadEntryID,
	}, nil
}

func (duraSessionSourceAdapter) ReadSnapshot(ctx context.Context, path string) (memory.DuraTranscriptSnapshot, error) {
	raw, err := durablesession.ReadTranscriptSnapshot(ctx, path)
	if err != nil {
		return memory.DuraTranscriptSnapshot{}, translateDuraSchemaError(err)
	}
	out := memory.DuraTranscriptSnapshot{
		Uninitialized:  raw.Uninitialized,
		SessionID:      raw.SessionID,
		MetadataID:     raw.Metadata.ID,
		CWD:            raw.Metadata.CWD,
		SchemaVersion:  raw.SchemaVersion,
		WatermarkSeq:   raw.WatermarkSeq,
		HeadEntryID:    raw.HeadEntryID,
		ActiveBranchID: raw.ActiveBranchID,
	}
	if raw.Uninitialized {
		return out, nil
	}
	activeBranch, err := transcript.Branch(raw.Entries, raw.HeadEntryID)
	if err != nil {
		return memory.DuraTranscriptSnapshot{}, err
	}
	out.LastTurnTime = duraLastTurnTimeFromBranch(activeBranch)
	for i, entry := range activeBranch {
		if entry.Type != transcript.EntryMessage || entry.Message == nil {
			continue
		}
		turn, ok := duraEntryToTurn(entry, i+1)
		if !ok || turn.Role != "user" || strings.TrimSpace(turn.Text) == "" {
			continue
		}
		out.FirstUserText = turn.Text
		break
	}
	allEntries := raw.Entries
	out.SelectNewTurns = func(prevLastEntryID string, hasPrev bool) []memory.DuraTurn {
		newEntries := selectNewDuraBranchEntries(allEntries, activeBranch, prevLastEntryID, hasPrev)
		return projectDuraEntries(newEntries, activeBranch)
	}
	return out, nil
}

func (duraSessionSourceAdapter) ReadRoutedUserEntryIDs(ctx context.Context, path string) ([]string, error) {
	var routed []string
	if err := durable.ReadConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		for _, sub := range view.Submissions {
			if sub.Routed {
				routed = append(routed, sub.UserEntryID)
			}
		}
		return nil
	}); err != nil {
		return nil, translateDuraSchemaError(err)
	}
	return routed, nil
}

func duraLastTurnTimeFromBranch(branch []transcript.Entry) time.Time {
	var latest time.Time
	for _, entry := range branch {
		if entry.Time.After(latest) {
			latest = entry.Time
		}
	}
	return latest
}

// selectNewDuraBranchEntries returns entries on activeBranch not yet covered by
// prevLastEntryID. If prevLastEntryID is on activeBranch, everything strictly
// after it is returned. If the conversation branched away from prevLastEntryID,
// any shared ancestor prefix is excluded and the new branch entries are returned.
func selectNewDuraBranchEntries(allEntries, activeBranch []transcript.Entry, prevLastEntryID string, hasPrev bool) []transcript.Entry {
	if !hasPrev || prevLastEntryID == "" {
		return activeBranch
	}
	for i, entry := range activeBranch {
		if entry.ID == prevLastEntryID {
			if i+1 >= len(activeBranch) {
				return nil
			}
			return activeBranch[i+1:]
		}
	}
	// Branch switch: compute shared ancestor prefix of prevLastEntryID so we
	// don't re-project ancestors already ingested before the fork.
	seen := make(map[string]bool)
	if prevBranch, err := transcript.Branch(allEntries, prevLastEntryID); err == nil {
		for _, entry := range prevBranch {
			seen[entry.ID] = true
		}
	}
	var out []transcript.Entry
	for _, entry := range activeBranch {
		if seen[entry.ID] {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func projectDuraEntries(entries []transcript.Entry, activeBranch []transcript.Entry) []memory.DuraTurn {
	seqByID := make(map[string]int, len(activeBranch))
	for i, entry := range activeBranch {
		seqByID[entry.ID] = i + 1
	}
	var out []memory.DuraTurn
	for _, entry := range entries {
		seq := seqByID[entry.ID]
		switch entry.Type {
		case transcript.EntryMessage:
			if entry.Message == nil {
				continue
			}
			turn, ok := duraEntryToTurn(entry, seq)
			if ok {
				out = append(out, memory.DuraTurn{EntryID: entry.ID, Turn: turn})
			}
		case transcript.EntryBranchSummary:
			if entry.BranchSummary != nil && strings.TrimSpace(entry.BranchSummary.Summary) != "" {
				out = append(out, memory.DuraTurn{
					EntryID: entry.ID,
					Turn: memory.SessionTurn{
						TurnSeq: seq,
						Role:    "summary",
						Text:    strings.TrimSpace(entry.BranchSummary.Summary),
						At:      entry.Time,
					},
				})
			}
		}
	}
	return out
}

// duraEntryToTurn projects one transcript message entry into a raw memory turn.
// Rune limits, string dedupe, and file caps stay inside memory so the adapter
// never duplicates memory's ingestion heuristics.
func duraEntryToTurn(entry transcript.Entry, seq int) (memory.SessionTurn, bool) {
	msg := entry.Message
	role := strings.ToLower(strings.TrimSpace(msg.Role))
	if role == "custom" {
		role = "user"
	}
	turn := memory.SessionTurn{
		TurnSeq: seq,
		Role:    role,
		At:      entry.Time,
	}
	var texts []string
	var tools []string
	var files []string
	var errParts []string

	for _, blk := range msg.Content {
		switch blk.Type {
		case "text":
			if t := strings.TrimSpace(blk.Text); t != "" {
				if role == "tool" && msg.IsError {
					errParts = append(errParts, t)
				} else {
					texts = append(texts, t)
				}
			}
		case "tool_call":
			if name := strings.TrimSpace(blk.Name); name != "" {
				tools = append(tools, name)
			}
			if len(blk.Arguments) > 0 {
				var parsed any
				if err := json.Unmarshal(blk.Arguments, &parsed); err == nil {
					files = append(files, extractPathsFromAny(parsed)...)
				}
			}
		}
	}
	if role == "tool" && !msg.IsError {
		// Non-error tool outputs are noisy; skip unless they carry nothing else.
		return memory.SessionTurn{}, false
	}
	if len(texts) > 0 {
		turn.Text = strings.Join(texts, "\n")
	}
	if len(errParts) > 0 {
		turn.ErrorSnippet = strings.Join(errParts, "\n")
	}
	if len(tools) > 0 {
		turn.ToolNames = tools
	}
	if len(files) > 0 {
		turn.Files = files
	}
	if turn.Text == "" && len(turn.ToolNames) == 0 && turn.ErrorSnippet == "" {
		return memory.SessionTurn{}, false
	}
	return turn, true
}

func extractPathsFromAny(v any) []string {
	var out []string
	switch val := v.(type) {
	case map[string]any:
		for k, item := range val {
			lk := strings.ToLower(k)
			if s, ok := item.(string); ok && (lk == "path" || lk == "file" || lk == "file_path" || lk == "filepath") {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			} else {
				out = append(out, extractPathsFromAny(item)...)
			}
		}
	case []any:
		for _, item := range val {
			out = append(out, extractPathsFromAny(item)...)
		}
	}
	return out
}
