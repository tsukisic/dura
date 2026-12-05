package memory

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func summaryFilename(s Summary) string {
	level := summaryLevel(s)
	return fmt.Sprintf("%s_to_%s_%s.md",
		formatSummaryFileTime(s.From.Local()),
		formatSummaryFileTime(s.To.Local()),
		level,
	)
}

func formatSummaryFileTime(t time.Time) string {
	base := t.Format("2006-01-02_15-04-05")
	if ns := t.Nanosecond(); ns != 0 {
		return fmt.Sprintf("%s.%09d", base, ns)
	}
	return base
}

func yamlJSONQuote(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}

func parseSummaryScalar(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, `"`) {
		var out string
		if err := json.Unmarshal([]byte(raw), &out); err == nil {
			return out
		}
		if out, err := strconv.Unquote(raw); err == nil {
			return out
		}
	}
	if len(raw) >= 2 && strings.HasPrefix(raw, `'`) && strings.HasSuffix(raw, `'`) {
		return strings.ReplaceAll(raw[1:len(raw)-1], "''", "'")
	}
	return raw
}

// formatSummaryMarkdown serializes an activity summary as YAML frontmatter +
// raw Markdown body so both Control's UI and downstream Agents/humans can read
// the same file without JSON newline escaping.
func formatSummaryMarkdown(s Summary) []byte {
	s.Level = summaryLevel(s)
	var b strings.Builder
	b.WriteString("---\n")
	fmt.Fprintf(&b, "level: %s\n", s.Level)
	fmt.Fprintf(&b, "from: %s\n", yamlJSONQuote(s.From.Format(time.RFC3339Nano)))
	fmt.Fprintf(&b, "to: %s\n", yamlJSONQuote(s.To.Format(time.RFC3339Nano)))
	if !s.CreatedAt.IsZero() {
		fmt.Fprintf(&b, "created_at: %s\n", yamlJSONQuote(s.CreatedAt.Format(time.RFC3339Nano)))
	}
	if s.Model != "" {
		fmt.Fprintf(&b, "model: %s\n", yamlJSONQuote(s.Model))
	}
	if s.Title != "" {
		fmt.Fprintf(&b, "title: %s\n", yamlJSONQuote(s.Title))
	}
	if len(s.Sources) > 0 {
		b.WriteString("sources:\n")
		for _, src := range s.Sources {
			fmt.Fprintf(&b, "  - id: %s\n", yamlJSONQuote(src.ID))
			if src.Name != "" {
				fmt.Fprintf(&b, "    name: %s\n", yamlJSONQuote(src.Name))
			}
			if src.Detail != "" {
				fmt.Fprintf(&b, "    detail: %s\n", yamlJSONQuote(src.Detail))
			}
			if src.Path != "" {
				fmt.Fprintf(&b, "    path: %s\n", yamlJSONQuote(src.Path))
			}
		}
	}
	b.WriteString("---\n\n")
	b.WriteString(strings.TrimSpace(s.Text))
	b.WriteByte('\n')
	return []byte(b.String())
}

func parseSummaryMarkdown(data []byte) (Summary, error) {
	raw := strings.ReplaceAll(string(data), "\r\n", "\n")
	if !strings.HasPrefix(raw, "---\n") {
		return Summary{}, errors.New("missing summary frontmatter")
	}
	rest := raw[4:]
	end := strings.Index(rest, "\n---\n")
	sepLen := 5
	if end < 0 {
		if strings.HasSuffix(rest, "\n---") {
			end = len(rest) - 4
			sepLen = 4
		} else {
			return Summary{}, errors.New("unterminated summary frontmatter")
		}
	}
	fm := rest[:end]
	body := strings.TrimSpace(rest[end+sepLen:])

	var s Summary
	inSources := false
	for _, line := range strings.Split(fm, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if inSources {
			if strings.HasPrefix(line, "  - ") {
				s.Sources = append(s.Sources, Item{})
				kv := strings.TrimPrefix(line, "  - ")
				applySummarySourceField(&s.Sources[len(s.Sources)-1], kv)
				continue
			}
			if strings.HasPrefix(line, "    ") && len(s.Sources) > 0 {
				applySummarySourceField(&s.Sources[len(s.Sources)-1], strings.TrimSpace(line))
				continue
			}
			inSources = false
		}
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		switch key {
		case "level":
			s.Level = parseSummaryScalar(val)
		case "from":
			if ts, err := time.Parse(time.RFC3339Nano, parseSummaryScalar(val)); err == nil {
				s.From = ts
			}
		case "to":
			if ts, err := time.Parse(time.RFC3339Nano, parseSummaryScalar(val)); err == nil {
				s.To = ts
			}
		case "created_at":
			if ts, err := time.Parse(time.RFC3339Nano, parseSummaryScalar(val)); err == nil {
				s.CreatedAt = ts
			}
		case "model":
			s.Model = parseSummaryScalar(val)
		case "title":
			s.Title = parseSummaryScalar(val)
		case "sources":
			inSources = true
		}
	}
	s.Level = summaryLevel(s)
	s.Text = body
	if !s.To.After(s.From) || s.Text == "" {
		return Summary{}, errors.New("invalid summary content or time range")
	}
	return s, nil
}

func applySummarySourceField(item *Item, kv string) {
	key, val, ok := strings.Cut(kv, ":")
	if !ok {
		return
	}
	v := parseSummaryScalar(val)
	switch strings.TrimSpace(key) {
	case "id":
		item.ID = v
	case "name":
		item.Name = v
	case "detail":
		item.Detail = v
	case "path":
		item.Path = v
	}
}
