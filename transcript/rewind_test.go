package transcript

import (
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
)

func TestPlanRewindListCountPrefixAndRoot(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	entries := []Entry{
		{ID: "entry-user-001", ParentID: "", Type: EntryMessage, Time: t0, Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "first\nquestion"}}}},
		{ID: "asst-alpha-001", ParentID: "entry-user-001", Type: EntryMessage, Time: t0.Add(time.Second), Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "first answer"}}}},
		{ID: "entry-user-002", ParentID: "asst-alpha-001", Type: EntryMessage, Time: t0.Add(2 * time.Second), Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "second question"}}}},
		{ID: "asst-beta-002", ParentID: "entry-user-002", Type: EntryMessage, Time: t0.Add(3 * time.Second), Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "second answer"}}}},
		{ID: "entry-ambig-aa1", ParentID: "asst-alpha-001", Type: EntryBranch, Time: t0.Add(4 * time.Second)},
		{ID: "entry-ambig-aa2", ParentID: "asst-alpha-001", Type: EntryBranch, Time: t0.Add(5 * time.Second)},
	}
	head := "asst-beta-002"

	// 1. list
	listPlan, err := PlanRewind(entries, head, "list")
	if err != nil {
		t.Fatalf("PlanRewind(list): %v", err)
	}
	if !listPlan.ListOnly || len(listPlan.Turns) != 2 {
		t.Fatalf("listPlan = %+v, want ListOnly with 2 turns", listPlan)
	}
	if listPlan.Turns[0].EntryID != "entry-user-002" || listPlan.Turns[0].Index != 1 {
		t.Fatalf("turn[0] = %+v", listPlan.Turns[0])
	}
	if listPlan.Turns[1].EntryID != "entry-user-001" || listPlan.Turns[1].Preview != "first question" {
		t.Fatalf("turn[1] = %+v", listPlan.Turns[1])
	}
	listText := FormatRewindList(listPlan.Turns, head)
	if !strings.Contains(listText, "second question") || !strings.Contains(listText, "first question") {
		t.Fatalf("unexpected listText:\n%s", listText)
	}

	// 2. default (n=1)
	p1, err := PlanRewind(entries, head, "")
	if err != nil {
		t.Fatalf("PlanRewind(''): %v", err)
	}
	if p1.TargetEntryID != "asst-alpha-001" || p1.RewoundTurns != 1 {
		t.Fatalf("default rewind = %+v, want target=asst-alpha-001 turns=1", p1)
	}

	// 3. n=2 -> root ("")
	p2, err := PlanRewind(entries, head, "2")
	if err != nil {
		t.Fatalf("PlanRewind(2): %v", err)
	}
	if p2.TargetEntryID != "" || p2.RewoundTurns != 2 {
		t.Fatalf("rewind 2 = %+v, want root target and turns=2", p2)
	}

	// 4. n=5 (past turn 1) -> root ("")
	pPast, err := PlanRewind(entries, head, "5")
	if err != nil {
		t.Fatalf("PlanRewind(5): %v", err)
	}
	if pPast.TargetEntryID != "" || pPast.RewoundTurns != 2 {
		t.Fatalf("rewind 5 = %+v, want root target and turns=2", pPast)
	}

	// 5. exact ID and unambiguous >=6-char prefix
	pExact, err := PlanRewind(entries, head, "asst-beta-002")
	if err != nil || !pExact.MatchedByID || pExact.TargetEntryID != "asst-beta-002" {
		t.Fatalf("exact ID = %+v, err=%v", pExact, err)
	}
	pPrefix, err := PlanRewind(entries, head, "asst-alpha")
	if err != nil || !pPrefix.MatchedByID || pPrefix.TargetEntryID != "asst-alpha-001" {
		t.Fatalf("prefix ID = %+v, err=%v", pPrefix, err)
	}

	// 6. errors: ambiguous prefix, short non-exact prefix, non-positive count, extra args
	if _, err := PlanRewind(entries, head, "entry-ambig-"); err == nil {
		t.Fatal("expected error for ambiguous prefix")
	}
	if _, err := PlanRewind(entries, head, "entry"); err == nil {
		t.Fatal("expected error for <6-char non-exact prefix")
	}
	if _, err := PlanRewind(entries, head, "0"); err == nil {
		t.Fatal("expected error for count=0")
	}
	if _, err := PlanRewind(entries, head, "1 extra"); err == nil {
		t.Fatal("expected error for extra args")
	}
}

func TestPlanRewindRejectsIncompleteToolBatchAndActiveBranchID(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	entries := []Entry{
		{ID: "u-100001", ParentID: "", Type: EntryMessage, Time: t0, Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "run two tools"}}}},
		{ID: "a-call01", ParentID: "u-100001", Type: EntryMessage, Time: t0.Add(time.Second), Message: &agent.Message{
			Role: "assistant",
			Content: []agent.Block{
				{Type: "tool_call", ID: "tc1", Name: "read"},
				{Type: "tool_call", ID: "tc2", Name: "read"},
			},
		}},
		{ID: "t-res001", ParentID: "a-call01", Type: EntryMessage, Time: t0.Add(2 * time.Second), Message: &agent.Message{
			Role: "tool", ToolCallID: "tc1", Content: []agent.Block{{Type: "text", Text: "ok1"}},
		}},
		{ID: "t-res002", ParentID: "t-res001", Type: EntryMessage, Time: t0.Add(3 * time.Second), Message: &agent.Message{
			Role: "tool", ToolCallID: "tc2", Content: []agent.Block{{Type: "text", Text: "ok2"}},
		}},
		{ID: "a-done01", ParentID: "t-res002", Type: EntryMessage, Time: t0.Add(4 * time.Second), Message: &agent.Message{
			Role: "assistant", Content: []agent.Block{{Type: "text", Text: "all done"}},
		}},
	}
	head := "a-done01"

	// Rewinding to assistant tool-call node or partial tool result must be rejected.
	if _, err := PlanRewind(entries, head, "a-call01"); err == nil || !strings.Contains(err.Error(), "incomplete tool-call batch") {
		t.Fatalf("expected incomplete tool-call batch error for a-call01, got %v", err)
	}
	if _, err := PlanRewind(entries, head, "t-res001"); err == nil || !strings.Contains(err.Error(), "incomplete tool-call batch") {
		t.Fatalf("expected incomplete tool-call batch error for t-res001, got %v", err)
	}

	// Rewinding to the user entry before the batch or to the final tool result succeeds.
	if p, err := PlanRewind(entries, head, "u-100001"); err != nil || p.TargetEntryID != "u-100001" {
		t.Fatalf("expected u-100001 allowed, got %+v err=%v", p, err)
	}
	if p, err := PlanRewind(entries, head, "t-res002"); err != nil || p.TargetEntryID != "t-res002" {
		t.Fatalf("expected t-res002 (complete batch) allowed, got %+v err=%v", p, err)
	}

	// ActiveBranchID returns root entry before any fork, and the branch entry after fork.
	if got := ActiveBranchID(entries, head); got != "u-100001" {
		t.Fatalf("ActiveBranchID before fork = %q, want u-100001", got)
	}
	entriesWithBranch := append(entries, Entry{ID: "br-00001", ParentID: "u-100001", Type: EntryBranch, Time: t0.Add(5 * time.Second)})
	if got := ActiveBranchID(entriesWithBranch, "br-00001"); got != "br-00001" {
		t.Fatalf("ActiveBranchID after fork = %q, want br-00001", got)
	}
}
