package tui

import (
	"context"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	journal "github.com/tsukisic/dura/transcript"
)

type treeHistoryConversation struct {
	idleConversation
	entries []journal.Entry
	head    string
}

func (c *treeHistoryConversation) Entries() []journal.Entry           { return c.entries }
func (c *treeHistoryConversation) Head() string                       { return c.head }
func (c *treeHistoryConversation) Fork(context.Context, string) error { return nil }

type messageHistoryConversation struct {
	idleConversation
	messages []agent.Message
}

func (c *messageHistoryConversation) Messages() []agent.Message { return c.messages }

func TestPlanBarLiveUpdatesAndClear(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	m := newModel(context.Background(), idleConversation{}, nil, nil, nil)
	m.resize(80, 24)

	// No plan initially.
	if got := ansi.Strip(m.View().Content); strings.Contains(got, "Plan (") {
		t.Fatalf("expected no plan bar initially, got:\n%s", got)
	}
	initialVPHeight := m.viewport.Height()

	// Live EventToolExecutionEnd with lifted ToolPreview (durable session path).
	blocks := sdk.NewPlanToolResult("Plan updated:", sdk.PlanPreview{
		Entries: []sdk.PlanEntry{
			{Content: "Inspect repository", Priority: "high", Status: "completed"},
			{Content: "Implement plan bar", Priority: "medium", Status: "in_progress"},
			{Content: "Run verification", Priority: "low", Status: "pending"},
		},
	})
	msg := agent.ToolResultMessage("tc-1", blocks, nil)
	entry := journal.MessageEntry(msg)
	entry.ID = "entry-plan-1"
	m.event(entry.ToolEndEvent("update_plan"))

	if len(m.activePlan) != 3 {
		t.Fatalf("activePlan len = %d, want 3", len(m.activePlan))
	}
	if m.viewport.Height() != initialVPHeight-4 {
		t.Fatalf("viewport height = %d, want %d (reduced by 4 plan lines)", m.viewport.Height(), initialVPHeight-4)
	}
	rendered := ansi.Strip(m.View().Content)
	for _, want := range []string{
		"Plan (1/3)",
		"[✓] Inspect repository",
		"[▸] Implement plan bar",
		"[ ] Run verification",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("plan bar view missing %q:\n%s", want, rendered)
		}
	}

	// Failed update_plan event must not clobber the active plan.
	failedMsg := agent.ToolResultMessage("tc-fail", []agent.Block{{Type: "text", Text: "invalid args"}}, context.DeadlineExceeded)
	m.event(agent.ToolEndEvent("entry-fail", "update_plan", failedMsg))
	if len(m.activePlan) != 3 {
		t.Fatalf("failed tool call clobbered activePlan: %+v", m.activePlan)
	}

	// Live EventToolExecutionEnd with inline block ToolPreview (non-durable path).
	inlineBlocks := sdk.NewPlanToolResult("Plan updated:", sdk.PlanPreview{
		Entries: []sdk.PlanEntry{
			{Content: "Inspect repository", Priority: "high", Status: "completed"},
			{Content: "Implement plan bar", Priority: "medium", Status: "completed"},
		},
	})
	inlineMsg := agent.ToolResultMessage("tc-2", inlineBlocks, nil)
	m.event(agent.ToolEndEvent("entry-plan-2", "update_plan", inlineMsg))
	if got := ansi.Strip(m.View().Content); !strings.Contains(got, "Plan (2/2)") {
		t.Fatalf("expected updated plan progress Plan (2/2), got:\n%s", got)
	}

	// Clear: true hides the bar and restores viewport height.
	clearBlocks := sdk.NewPlanToolResult("Plan cleared.", sdk.PlanPreview{Clear: true})
	clearEntry := journal.MessageEntry(agent.ToolResultMessage("tc-3", clearBlocks, nil))
	clearEntry.ID = "entry-plan-3"
	m.event(clearEntry.ToolEndEvent("update_plan"))

	if len(m.activePlan) != 0 {
		t.Fatalf("expected activePlan cleared, got %+v", m.activePlan)
	}
	if m.viewport.Height() != initialVPHeight {
		t.Fatalf("viewport height after clear = %d, want %d", m.viewport.Height(), initialVPHeight)
	}
	if got := ansi.Strip(m.View().Content); strings.Contains(got, "Plan (") {
		t.Fatalf("expected plan bar hidden after clear, got:\n%s", got)
	}
}

func TestPlanBarHistoryReplayAndSessionReset(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	firstEntry := journal.MessageEntry(agent.ToolResultMessage("tc-1", sdk.NewPlanToolResult("Plan updated:", sdk.PlanPreview{
		Entries: []sdk.PlanEntry{
			{Content: "Old step", Priority: "medium", Status: "in_progress"},
		},
	}), nil))
	firstEntry.ID = "e1"

	secondEntry := journal.MessageEntry(agent.ToolResultMessage("tc-2", sdk.NewPlanToolResult("Plan updated:", sdk.PlanPreview{
		Entries: []sdk.PlanEntry{
			{Content: "Old step", Priority: "medium", Status: "completed"},
			{Content: "Restored step", Priority: "high", Status: "in_progress"},
		},
	}), nil))
	secondEntry.ID = "e2"
	secondEntry.ParentID = "e1"

	// Alternate branch that cleared the plan.
	clearEntry := journal.MessageEntry(agent.ToolResultMessage("tc-3", sdk.NewPlanToolResult("Plan cleared.", sdk.PlanPreview{Clear: true}), nil))
	clearEntry.ID = "e3"
	clearEntry.ParentID = "e1"

	convo := &treeHistoryConversation{
		entries: []journal.Entry{firstEntry, secondEntry, clearEntry},
		head:    "e2",
	}
	m := newModel(context.Background(), convo, nil, nil, nil)
	m.resize(80, 24)

	if len(m.activePlan) != 2 || m.activePlan[1].Content != "Restored step" {
		t.Fatalf("history replay activePlan = %+v", m.activePlan)
	}
	rendered := ansi.Strip(m.View().Content)
	if !strings.Contains(rendered, "Plan (1/2)") || !strings.Contains(rendered, "[▸] Restored step") {
		t.Fatalf("restored plan bar missing expected content:\n%s", rendered)
	}

	// Switching branch to the cleared branch clears the plan bar.
	convo.head = "e3"
	m.event(agent.Event{Type: agent.EventBranchChanged})
	if len(m.activePlan) != 0 {
		t.Fatalf("expected cleared plan after branch change to e3, got %+v", m.activePlan)
	}

	// Switching back to e2 restores again, and sessionChanging clears immediately.
	convo.head = "e2"
	m.event(agent.Event{Type: agent.EventBranchChanged})
	if len(m.activePlan) != 2 {
		t.Fatalf("expected restored plan after switching back to e2, got %+v", m.activePlan)
	}
	m.sessionChanging()
	if len(m.activePlan) != 0 {
		t.Fatalf("expected sessionChanging to reset activePlan, got %+v", m.activePlan)
	}

	// Plain Messages() fallback history replay (without treeConversation).
	plainConvo := &messageHistoryConversation{
		messages: []agent.Message{
			agent.ToolResultMessage("tc-plain", sdk.NewPlanToolResult("Plan updated:", sdk.PlanPreview{
				Entries: []sdk.PlanEntry{{Content: "Plain history step", Priority: "medium", Status: "pending"}},
			}), nil),
		},
	}
	mPlain := newModel(context.Background(), plainConvo, nil, nil, nil)
	mPlain.resize(80, 24)
	if len(mPlain.activePlan) != 1 || mPlain.activePlan[0].Content != "Plain history step" {
		t.Fatalf("plain history replay activePlan = %+v", mPlain.activePlan)
	}
}

func TestPlanBarCompactTruncationAndNarrowDimensions(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	entries := []sdk.PlanEntry{
		{Content: "Step 1 completed long description that exceeds narrow terminal widths easily", Priority: "high", Status: "completed"},
		{Content: "Step 2 completed", Priority: "medium", Status: "completed"},
		{Content: "Step 3 currently running with\nembedded newline and very long text to truncate", Priority: "high", Status: "in_progress"},
		{Content: "Step 4 pending", Priority: "medium", Status: "pending"},
		{Content: "Step 5 pending", Priority: "low", Status: "pending"},
		{Content: "Step 6 pending", Priority: "low", Status: "pending"},
	}
	m := newModel(context.Background(), idleConversation{}, nil, nil, nil)
	m.applyPlanPreview(sdk.PlanPreview{Entries: entries})

	// Line count invariant between layout accounting and actual rendered lines.
	colors := terminalPalette(false)
	for entryCount := 0; entryCount <= len(entries); entryCount++ {
		for budget := 0; budget <= 6; budget++ {
			lines := renderPlanBarLines(entries[:entryCount], 60, budget, colors)
			want := planBarLineCount(entryCount, budget)
			if len(lines) != want {
				t.Fatalf("entries=%d budget=%d: rendered %d lines, planBarLineCount=%d", entryCount, budget, len(lines), want)
			}
		}
	}

	// Standard height caps displayed plan lines to maxPlanBarLines (5) with overflow summary.
	m.resize(40, 24)
	budget := m.planBarBudget(m.availableBodyHeight(), true)
	lines := renderPlanBarLines(m.activePlan, 40, budget, m.colors)
	if len(lines) != maxPlanBarLines {
		t.Fatalf("expected %d capped lines, got %d: %q", maxPlanBarLines, len(lines), lines)
	}
	joined := ansi.Strip(strings.Join(lines, "\n"))
	if !strings.Contains(joined, "Plan (2/6)") || !strings.Contains(joined, "[▸] Step 3 currently running") || !strings.Contains(joined, "+3 more") {
		t.Fatalf("unexpected capped plan bar:\n%s", joined)
	}
	for i, line := range lines {
		if strings.Contains(line, "\n") {
			t.Fatalf("plan line %d contains embedded newline: %q", i, line)
		}
		if w := ansi.StringWidth(line); w > 40 {
			t.Fatalf("plan line %d width %d exceeds terminal width 40: %q", i, w, ansi.Strip(line))
		}
	}

	// Narrow and short terminals must render without panic or overflow.
	for _, dim := range []struct{ w, h int }{
		{1, 4}, {10, 6}, {18, 10}, {25, 12}, {80, 24},
	} {
		m.resize(dim.w, dim.h)
		v := m.View()
		if v.Content != "" {
			for i, line := range strings.Split(v.Content, "\n") {
				if w := ansi.StringWidth(line); w > dim.w {
					t.Errorf("dim %dx%d line %d width %d > %d: %q", dim.w, dim.h, i, w, dim.w, ansi.Strip(line))
				}
			}
		}
	}
}

func TestPlanBarRelayoutAfterPanelCloseViaMouseAndCustomKey(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	m := newModel(context.Background(), idleConversation{}, nil, nil, nil)
	m.resize(80, 24)
	m.activePlan = []sdk.PlanEntry{
		{Content: "Step one", Status: "completed"},
		{Content: "Step two", Status: "in_progress"},
		{Content: "Step three", Status: "pending"},
	}
	m.layout()
	wantVPHeight := m.viewport.Height()

	// 1. Closing a panel via mouse click (selectPanelItem) must re-run layout
	// so viewport height shrinks back for the restored plan bar.
	p1 := &panel{
		title: "Confirm",
		items: []panelItem{{
			label: "Close me",
			action: func() tea.Cmd {
				m.panel = nil
				return nil
			},
		}},
	}
	m.openPanel(p1)
	if m.viewport.Height() <= wantVPHeight {
		t.Fatalf("expected viewport height to expand while panel hides plan bar: got %d, plan height %d", m.viewport.Height(), wantVPHeight)
	}
	// Item row is right below the panel heading.
	clickY := p1.headingHeight()
	if p1.anchored {
		clickY += m.viewport.Height()
	}
	m.selectPanelItem(clickY)
	if m.panel != nil {
		t.Fatal("expected selectPanelItem to close panel")
	}
	if m.viewport.Height() != wantVPHeight {
		t.Fatalf("viewport height after mouse panel close = %d, want %d", m.viewport.Height(), wantVPHeight)
	}
	if lines := strings.Split(m.View().Content, "\n"); len(lines) > m.height {
		t.Fatalf("view overflowed terminal height after mouse close: %d > %d", len(lines), m.height)
	}

	// 2. Closing a panel via custom p.key handler must likewise re-run layout.
	p2 := &panel{
		title: "Custom key",
		key: func(key string) (tea.Cmd, bool) {
			if key == "y" {
				m.panel = nil
				return nil, true
			}
			return nil, false
		},
	}
	m.openPanel(p2)
	m.panelKey(tea.KeyPressMsg{Code: 'y', Text: "y"})
	if m.panel != nil {
		t.Fatal("expected p.key to close panel")
	}
	if m.viewport.Height() != wantVPHeight {
		t.Fatalf("viewport height after custom p.key close = %d, want %d", m.viewport.Height(), wantVPHeight)
	}
	if lines := strings.Split(m.View().Content, "\n"); len(lines) > m.height {
		t.Fatalf("view overflowed terminal height after custom p.key close: %d > %d", len(lines), m.height)
	}
}
