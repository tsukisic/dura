package codingtools

import (
	"fmt"
	"sort"
	"strings"
)

type editSpan struct {
	oldStart, oldEnd, newStart, newEnd int
}

// Each span records an actual replacement, in byte offsets before and after
// applying the edit. Expand to complete lines before comparing the regions.
func editDiff(before, after string, spans []editSpan) string {
	oldBorders, newBorders := physicalLineBorders(before), physicalLineBorders(after)
	var hunks []editSpan
	for _, span := range spans {
		oldStart := sort.SearchInts(oldBorders, span.oldStart+1) - 1
		newStart := sort.SearchInts(newBorders, span.newStart+1) - 1
		if oldBorders[oldStart] != span.oldStart && newBorders[newStart] == span.newStart && newStart > 0 {
			newStart--
		} else if newBorders[newStart] != span.newStart && oldBorders[oldStart] == span.oldStart && oldStart > 0 {
			oldStart--
		}
		oldEnd := sort.SearchInts(oldBorders, span.oldEnd)
		newEnd := sort.SearchInts(newBorders, span.newEnd)
		if oldBorders[oldEnd] != span.oldEnd && newBorders[newEnd] == span.newEnd {
			newEnd = min(newEnd+1, len(newBorders)-1)
		} else if newBorders[newEnd] != span.newEnd && oldBorders[oldEnd] == span.oldEnd {
			oldEnd = min(oldEnd+1, len(oldBorders)-1)
		}
		hunk := editSpan{oldStart, oldEnd, newStart, newEnd}
		if len(hunks) > 0 {
			last := &hunks[len(hunks)-1]
			if oldStart <= last.oldEnd || newStart <= last.newEnd {
				last.oldEnd = max(last.oldEnd, oldEnd)
				last.newEnd = max(last.newEnd, newEnd)
				continue
			}
		}
		hunks = append(hunks, hunk)
	}
	oldLine := func(i int) string { return before[oldBorders[i]:oldBorders[i+1]] }
	newLine := func(i int) string { return after[newBorders[i]:newBorders[i+1]] }
	output := &headOutput{maxLines: maxLines}
	for _, hunk := range hunks {
		for hunk.oldStart < hunk.oldEnd && hunk.newStart < hunk.newEnd && oldLine(hunk.oldStart) == newLine(hunk.newStart) {
			hunk.oldStart++
			hunk.newStart++
		}
		for hunk.oldStart < hunk.oldEnd && hunk.newStart < hunk.newEnd && oldLine(hunk.oldEnd-1) == newLine(hunk.newEnd-1) {
			hunk.oldEnd--
			hunk.newEnd--
		}
		for i := hunk.oldStart; i < hunk.oldEnd && output.limitedBy == ""; i++ {
			line := fmt.Sprintf("- %d %s", i+1, strings.TrimRight(oldLine(i), "\r\n"))
			output.add(line, len(line))
		}
		for i := hunk.newStart; i < hunk.newEnd && output.limitedBy == ""; i++ {
			line := fmt.Sprintf("+ %d %s", i+1, strings.TrimRight(newLine(i), "\r\n"))
			output.add(line, len(line))
		}
		if output.limitedBy != "" {
			return appendNotices(output.text.String(), []string{"Diff truncated"})
		}
	}
	return output.text.String()
}

func physicalLineBorders(text string) []int {
	borders := []int{0}
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\r':
			if i+1 < len(text) && text[i+1] == '\n' {
				i++
			}
			fallthrough
		case '\n':
			borders = append(borders, i+1)
		}
	}
	if borders[len(borders)-1] < len(text) {
		borders = append(borders, len(text))
	}
	return borders
}
