package tui

import (
	"strings"

	"github.com/charmbracelet/x/ansi"
	"github.com/rivo/uniseg"
)

type textRange struct {
	start, end int
}

// wrapLine returns byte ranges into one logical line. Unicode line breaks
// keep words and CJK punctuation together. An oversized segment falls back
// to grapheme boundaries so combining marks and emoji stay attached.
func wrapLine(line string, width int, words bool) []textRange {
	width = max(1, width)
	if ansi.StringWidth(line) <= width {
		return []textRange{{0, len(line)}}
	}

	var lines []textRange
	start, columns := 0, 0
	remainder, state := line, -1
	for len(remainder) > 0 {
		segment := remainder
		if words {
			segment, remainder, _, state = uniseg.FirstLineSegmentInString(remainder, state)
		} else {
			remainder = ""
		}
		end := len(line) - len(remainder)
		offset := end - len(segment)
		visible := segment
		if words && strings.Trim(segment, " ") != "" {
			visible = strings.TrimRight(segment, " ")
		}
		visibleColumns := ansi.StringWidth(visible)
		if columns+visibleColumns > width && offset > start {
			breakAt := offset
			if words {
				if trimmed := strings.TrimRight(line[start:offset], " "); trimmed != "" {
					breakAt = start + len(trimmed)
				}
			}
			lines = append(lines, textRange{start, breakAt})
			start, columns = offset, 0
		}

		if visibleColumns <= width {
			columns += visibleColumns + len(segment) - len(visible)
			continue
		}
		graphemeState := -1
		for rest := visible; len(rest) > 0; {
			var cluster string
			cluster, rest, _, graphemeState = uniseg.FirstGraphemeClusterInString(rest, graphemeState)
			size := ansi.StringWidth(cluster)
			if columns+size > width && offset > start {
				lines = append(lines, textRange{start, offset})
				start, columns = offset, 0
			}
			columns += size
			offset += len(cluster)
		}
		columns += len(segment) - len(visible)
	}

	end := len(line)
	if words && columns > width {
		end = start + len(strings.TrimRight(line[start:], " "))
	}
	if end > start {
		lines = append(lines, textRange{start, end})
	}
	return lines
}
