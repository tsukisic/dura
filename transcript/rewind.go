package transcript

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/tsukisic/dura/agent"
)

const (
	minEntryPrefixLen  = 6
	maxRewindListTurns = 20
	maxPreviewRunes    = 80
)

// RewindTurn summarizes one user turn on the active transcript branch.
type RewindTurn struct {
	Index    int // 1 = most recent user turn, 2 = previous, ...
	EntryID  string
	ParentID string
	Time     time.Time
	Preview  string
}

// RewindPlan describes the resolved action for a `/rewind` command.
type RewindPlan struct {
	ListOnly      bool
	Turns         []RewindTurn
	PrevHead      string
	TargetEntryID string // empty string means root
	RewoundTurns  int    // number of user turns rewound when targeting by count
	MatchedByID   bool
}

// PlanRewind resolves `/rewind [n|list|<entry_id>]` against a snapshot of
// transcript entries and active branch head without mutating state.
func PlanRewind(entries []Entry, head, args string) (RewindPlan, error) {
	branch, err := Branch(entries, head)
	if err != nil {
		return RewindPlan{}, err
	}
	var userEntries []Entry
	for _, entry := range branch {
		if entry.Type == EntryMessage && entry.Message != nil && entry.Message.Role == "user" {
			userEntries = append(userEntries, entry)
		}
	}
	turns := make([]RewindTurn, 0, len(userEntries))
	for i := len(userEntries) - 1; i >= 0; i-- {
		e := userEntries[i]
		turns = append(turns, RewindTurn{
			Index:    len(userEntries) - i,
			EntryID:  e.ID,
			ParentID: e.ParentID,
			Time:     e.Time,
			Preview:  singleLinePreview(messageText(*e.Message), maxPreviewRunes),
		})
	}

	fields := strings.Fields(args)
	if len(fields) > 1 {
		return RewindPlan{}, errors.New("usage: /rewind [n|list|<entry_id>]")
	}

	arg := ""
	if len(fields) == 1 {
		arg = fields[0]
	}

	if strings.EqualFold(arg, "list") {
		return RewindPlan{
			ListOnly: true,
			Turns:    turns,
			PrevHead: head,
		}, nil
	}

	// Default (empty arg) or explicit integer count.
	if arg == "" {
		return planRewindByCount(userEntries, head, 1)
	}
	if n, convErr := strconv.Atoi(arg); convErr == nil {
		// If an entry ID happens to match an exact numeric string (e.g. legacy
		// linear entry IDs) AND n <= 0, fall through; positive ints mean turn count.
		if n <= 0 {
			return RewindPlan{}, errors.New("rewind count must be a positive integer (e.g. /rewind 1 or /rewind list)")
		}
		return planRewindByCount(userEntries, head, n)
	}

	// Entry ID lookup across ALL entries in the projection tree (allows jumping
	// back to another branch or a previously rewound head).
	targetID, err := resolveEntryID(entries, arg)
	if err != nil {
		return RewindPlan{}, err
	}
	targetBranch, err := Branch(entries, targetID)
	if err != nil {
		return RewindPlan{}, err
	}
	if pending := pendingToolCallsOnBranch(targetBranch); len(pending) > 0 {
		return RewindPlan{}, fmt.Errorf(
			"cannot rewind to entry %s: target ends inside an incomplete tool-call batch (%d pending tool call(s)); target an entry before the tool call or after all tool results",
			targetID, len(pending),
		)
	}
	return RewindPlan{
		PrevHead:      head,
		TargetEntryID: targetID,
		MatchedByID:   true,
	}, nil
}

// ActiveBranchID returns the canonical branch identifier for head: the ID of
// the most recent EntryBranch or EntryBranchSummary on the active branch, or
// the root entry ID if no fork has occurred ("" when head is empty).
func ActiveBranchID(entries []Entry, head string) string {
	if head == "" || len(entries) == 0 {
		return ""
	}
	branch, err := Branch(entries, head)
	if err != nil || len(branch) == 0 {
		return ""
	}
	for i := len(branch) - 1; i >= 0; i-- {
		if branch[i].Type == EntryBranch || branch[i].Type == EntryBranchSummary {
			return branch[i].ID
		}
	}
	return branch[0].ID
}

func pendingToolCallsOnBranch(branch []Entry) []agent.Block {
	var msgs []agent.Message
	for _, entry := range branch {
		switch entry.Type {
		case EntryMessage:
			if entry.Message != nil {
				if projected, ok := ProjectMessage(*entry.Message); ok {
					msgs = append(msgs, projected)
				}
			}
		case EntryBranchSummary:
			if entry.BranchSummary != nil {
				msgs = append(msgs, entry.BranchSummary.Message())
			}
		case EntryCompaction:
			if entry.Compaction != nil {
				msgs = append(msgs, entry.Compaction.Message())
			}
		}
	}
	return PendingToolCalls(msgs)
}

func planRewindByCount(userEntries []Entry, head string, n int) (RewindPlan, error) {
	if len(userEntries) == 0 {
		return RewindPlan{}, errors.New("no user turns on the active branch to rewind")
	}
	if n >= len(userEntries) {
		target := ""
		if n == len(userEntries) {
			target = userEntries[0].ParentID
		}
		return RewindPlan{
			PrevHead:      head,
			TargetEntryID: target,
			RewoundTurns:  len(userEntries),
		}, nil
	}
	targetTurn := userEntries[len(userEntries)-n]
	return RewindPlan{
		PrevHead:      head,
		TargetEntryID: targetTurn.ParentID,
		RewoundTurns:  n,
	}, nil
}

func resolveEntryID(entries []Entry, query string) (string, error) {
	for _, entry := range entries {
		if entry.ID == query {
			return entry.ID, nil
		}
	}
	if len(query) < minEntryPrefixLen {
		return "", fmt.Errorf("unknown rewind target %q (use a positive turn count, 'list', or an entry ID / >=%d-char prefix)", query, minEntryPrefixLen)
	}
	var matches []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.ID, query) {
			matches = append(matches, entry.ID)
		}
	}
	switch len(matches) {
	case 0:
		return "", fmt.Errorf("entry ID %q not found", query)
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("ambiguous entry ID prefix %q (%d matches); provide more characters", query, len(matches))
	}
}

// FormatRewindList renders the active branch's recent user turns for `/rewind list`.
func FormatRewindList(turns []RewindTurn, head string) string {
	headLabel := shortEntryID(head)
	if headLabel == "" {
		headLabel = "root"
	}
	if len(turns) == 0 {
		return fmt.Sprintf("No user turns on the active branch (head: %s).", headLabel)
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Active branch user turns (head: %s):\n", headLabel)
	limit := min(len(turns), maxRewindListTurns)
	for i := 0; i < limit; i++ {
		t := turns[i]
		ts := "-"
		if !t.Time.IsZero() {
			ts = t.Time.UTC().Format("2006-01-02 15:04:05Z")
		}
		preview := t.Preview
		if preview == "" {
			preview = "(non-text message)"
		}
		fmt.Fprintf(&out, "  %d. [%s] %s  %s\n", t.Index, shortEntryID(t.EntryID), ts, preview)
	}
	if len(turns) > limit {
		fmt.Fprintf(&out, "  ... (%d more turns)\n", len(turns)-limit)
	}
	out.WriteString("Use /rewind <n> to rewind n turns, or /rewind <entry_id> to jump to any entry.")
	return out.String()
}

// FormatRewindResult renders the confirmation message after a projection-tree Fork.
func FormatRewindResult(plan RewindPlan, newHead string) string {
	prevLabel := plan.PrevHead
	if prevLabel == "" {
		prevLabel = "root"
	}
	targetLabel := plan.TargetEntryID
	if targetLabel == "" {
		targetLabel = "root"
	}
	newLabel := newHead
	if newLabel == "" {
		newLabel = "root"
	}
	var out strings.Builder
	if plan.MatchedByID {
		fmt.Fprintf(&out, "Rewound projection branch to entry %s (new head: %s, prev head: %s).", targetLabel, newLabel, prevLabel)
	} else {
		unit := "turns"
		if plan.RewoundTurns == 1 {
			unit = "turn"
		}
		fmt.Fprintf(&out, "Rewound %d user %s to %s (new head: %s, prev head: %s).", plan.RewoundTurns, unit, targetLabel, newLabel, prevLabel)
	}
	out.WriteString("\nHistory is preserved non-destructively in SQLite (workspace files unchanged).")
	if plan.PrevHead != "" {
		fmt.Fprintf(&out, "\nTo jump back: /rewind %s", plan.PrevHead)
	}
	return out.String()
}

func shortEntryID(id string) string {
	if len(id) <= 10 {
		return id
	}
	return id[:10]
}

func singleLinePreview(raw string, maxRunes int) string {
	var b strings.Builder
	prevSpace := true
	for _, r := range raw {
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	s := strings.TrimSpace(b.String())
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes-3]) + "..."
}
