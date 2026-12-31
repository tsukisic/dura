package tui

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

const maxPlanBarLines = 5

func (m *model) applyPlanPreview(preview sdk.PlanPreview) {
	if preview.Clear || len(preview.Entries) == 0 {
		m.activePlan = nil
		return
	}
	m.activePlan = slices.Clone(preview.Entries)
}

func planPreviewFromToolEnd(ev agent.Event) (sdk.PlanPreview, bool) {
	if ev.Error != "" || (ev.Message != nil && ev.Message.IsError) {
		return sdk.PlanPreview{}, false
	}
	if preview, ok := sdk.DecodePlanPreview(ev.ToolPreview); ok {
		return preview, true
	}
	if ev.Message != nil {
		return sdk.ExtractPlanPreview(ev.Message.Content)
	}
	return sdk.PlanPreview{}, false
}

func planPreviewFromMessage(msg agent.Message, rawPreview json.RawMessage) (sdk.PlanPreview, bool) {
	if msg.Role != "tool" || msg.IsError {
		return sdk.PlanPreview{}, false
	}
	if preview, ok := sdk.DecodePlanPreview(rawPreview); ok {
		return preview, true
	}
	return sdk.ExtractPlanPreview(msg.Content)
}

func (m *model) planBarBudget(availHeight int, visible bool) int {
	if !visible || len(m.activePlan) == 0 || m.width <= 0 || m.height <= 3 || availHeight < 3 {
		return 0
	}
	return min(maxPlanBarLines, availHeight/3)
}

func planBarLineCount(entryCount, budget int) int {
	if entryCount <= 0 || budget <= 0 {
		return 0
	}
	if budget == 1 {
		return 1
	}
	return min(1+entryCount, budget)
}

func renderPlanBarLines(entries []sdk.PlanEntry, width, budget int, colors palette) []string {
	if len(entries) == 0 || width <= 0 || budget <= 0 {
		return nil
	}
	completed := 0
	focus := -1
	firstPending := -1
	for i, entry := range entries {
		switch entry.Status {
		case "completed":
			completed++
		case "in_progress":
			if focus < 0 {
				focus = i
			}
		default:
			if firstPending < 0 {
				firstPending = i
			}
		}
	}
	if focus < 0 {
		if firstPending >= 0 {
			focus = firstPending
		} else {
			focus = 0
		}
	}

	header := colors.heading.Render(fmt.Sprintf("Plan (%d/%d)", completed, len(entries)))
	if budget == 1 {
		line := header + " " + colors.muted.Render("·") + " " + formatPlanEntry(entries[focus], colors)
		return []string{clipLine(line, width)}
	}

	bodySlots := budget - 1
	lines := make([]string, 0, min(1+len(entries), budget))
	lines = append(lines, clipLine(header, width))

	if len(entries) <= bodySlots {
		for _, entry := range entries {
			lines = append(lines, clipLine("  "+formatPlanEntry(entry, colors), width))
		}
		return lines
	}

	if bodySlots == 1 {
		suffix := colors.muted.Render(fmt.Sprintf(" (+%d more)", len(entries)-1))
		lines = append(lines, clipLine("  "+formatPlanEntry(entries[focus], colors)+suffix, width))
		return lines
	}

	shown := bodySlots - 1
	start := max(0, min(focus, len(entries)-shown))
	for _, entry := range entries[start : start+shown] {
		lines = append(lines, clipLine("  "+formatPlanEntry(entry, colors), width))
	}
	hidden := len(entries) - shown
	lines = append(lines, clipLine(colors.muted.Render(fmt.Sprintf("  … +%d more", hidden)), width))
	return lines
}

func formatPlanEntry(entry sdk.PlanEntry, colors palette) string {
	content := singleLine(entry.Content)
	switch entry.Status {
	case "completed":
		return colors.success.Render("[✓]") + " " + colors.muted.Render(content)
	case "in_progress":
		return colors.warning.Render("[▸]") + " " + colors.text.Render(content)
	default:
		return colors.muted.Render("[ ]") + " " + colors.text.Render(content)
	}
}
