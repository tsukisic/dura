package codingtools

import (
	"fmt"
	"strings"
)

const (
	maxLines = 2000
	maxBytes = 50 * 1024
)

type outputLimit string

const (
	byteLimit outputLimit = "bytes"
	lineLimit outputLimit = "lines"
)

// headOutput stores only whole lines that fit the caps. A caller that knows
// a line is oversized can provide its byte size without retaining its text.
type headOutput struct {
	text      strings.Builder
	lineCount int
	maxLines  int
	limitedBy outputLimit
}

func (o *headOutput) add(line string, size int) {
	if o.limitedBy != "" {
		return
	}
	if o.maxLines > 0 && o.lineCount == o.maxLines {
		o.limitedBy = lineLimit
		return
	}
	separator := 0
	if o.lineCount > 0 {
		separator = 1
	}
	if o.text.Len()+size+separator > maxBytes {
		o.limitedBy = byteLimit
		return
	}
	if separator > 0 {
		o.text.WriteByte('\n')
	}
	o.text.WriteString(line)
	o.lineCount++
}

// A terminal newline counts against the byte cap without adding a line.
func (o *headOutput) trailingNewline() {
	if o.limitedBy != "" || o.lineCount == 0 {
		return
	}
	if o.text.Len() < maxBytes {
		o.text.WriteByte('\n')
	} else if o.maxLines > 0 && o.lineCount == o.maxLines {
		o.limitedBy = lineLimit
	} else {
		o.limitedBy = byteLimit
	}
}

func (o *headOutput) withNotices(notices ...string) string {
	if o.limitedBy == byteLimit {
		notices = append(notices, formatSize(maxBytes)+" limit reached")
	}
	return appendNotices(o.text.String(), notices)
}

func appendNotices(text string, notices []string) string {
	if len(notices) == 0 {
		return text
	}
	return text + "\n\n[" + strings.Join(notices, ". ") + "]"
}

func formatSize(n int) string {
	switch {
	case n < 1024:
		return fmt.Sprintf("%dB", n)
	case n < 1024*1024:
		return fmt.Sprintf("%.1fKB", float64(n)/1024)
	default:
		return fmt.Sprintf("%.1fMB", float64(n)/(1024*1024))
	}
}
