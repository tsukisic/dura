package memory

import (
	"strings"
	"unicode"
)

// HarnessSpec declares how one host wraps system or harness metadata around a
// user's prompt. Envelopes are stripped by a single linear scanner instead of
// backtracking regular expressions, so a malformed or hostile prompt cannot
// trigger super-linear matching.
type HarnessSpec struct {
	Name              string
	BlockTags         []string // paired tags whose whole block is dropped
	ExtractTag        string   // paired tag whose bodies are the user's request
	UnwrapTags        []string // wrapper tags kept as inner text
	PromptMarkers     []string // literal markers that keep only the tail
	PreambleMarkers   []string // leading preamble markers dropped through PreambleEndTags
	PreambleEndTags   []string
	StripSenderPrefix bool
}

var commonEnvelopeBlockTags = []string{
	"t3_code_instructions",
	"dura-memory",
	"dura-memory-routed",
	"runtime_info",
	"additional_metadata",
	"voice_instructions",
	"environment_context",
	"user_instructions",
	"codex_internal_context",
	"system-reminder",
	"private",
	"subagent_notification",
	// Legacy Antigravity / Pi harness metadata blocks.
	"system_message",
	"user_rules",
	"user_settings_change",
	"workspace_folders",
	"mcp_servers",
	"skills",
	"dura_memory_recall",
}

func cloneSpec(name string) HarnessSpec {
	return HarnessSpec{
		Name:              name,
		BlockTags:         append([]string(nil), commonEnvelopeBlockTags...),
		ExtractTag:        "user_request",
		StripSenderPrefix: true,
	}
}

var harnessSpecs = func() map[string]HarnessSpec {
	specs := make(map[string]HarnessSpec, 6)
	defaultSpec := cloneSpec("default")
	specs[""] = defaultSpec

	agy := cloneSpec("agy")
	agy.UnwrapTags = []string{"user_input"}
	specs["agy"] = agy

	codex := cloneSpec("codex")
	codex.BlockTags = append(codex.BlockTags, "instructions")
	codex.PromptMarkers = []string{"# My request for Codex:"}
	codex.PreambleMarkers = []string{"# AGENTS.md instructions"}
	codex.PreambleEndTags = []string{"INSTRUCTIONS"}
	specs["codex"] = codex

	specs["dura"] = cloneSpec("dura")

	pi := cloneSpec("pi")
	specs["pi"] = pi

	roamSpec := cloneSpec("pi-roam")
	specs["pi-roam"] = roamSpec
	return specs
}()

func normalizeHarnessName(host string) string {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "antigravity", "gemini", "agy":
		return "agy"
	case "codex":
		return "codex"
	case "dura":
		return "dura"
	case "pi":
		return "pi"
	case "pi-roam", "pi_roam", "piroam":
		return "pi-roam"
	default:
		return ""
	}
}

func harnessSpecFor(host string) HarnessSpec {
	if spec, ok := harnessSpecs[normalizeHarnessName(host)]; ok {
		return spec
	}
	return harnessSpecs[""]
}

// normalizeHostPrompt is the package's single prompt-envelope entry point. It
// strips the host's known non-user blocks, extracts real user request bodies
// when present, and returns text safe for routing and hashing.
func normalizeHostPrompt(host, raw string) string {
	return stripPromptWithSpec(harnessSpecFor(host), raw, 0)
}

// stripHostEnvelopes applies the shared (host-agnostic) envelope rules.
func stripHostEnvelopes(raw string) string {
	return stripPromptWithSpec(harnessSpecFor(""), raw, 0)
}

const maxEnvelopeExtractDepth = 8

func stripPromptWithSpec(spec HarnessSpec, raw string, depth int) string {
	value := strings.TrimSpace(stripPrivateTagsLinear(raw))
	if value == "" {
		return ""
	}
	if spec.StripSenderPrefix {
		value = stripSenderPrefixes(value)
	}
	for _, marker := range spec.PromptMarkers {
		if index := indexFold(value, marker); index >= 0 {
			value = strings.TrimSpace(value[index+len(marker):])
			break
		}
	}
	for _, marker := range spec.PreambleMarkers {
		if hasPrefixFold(value, marker) {
			value = stripPreambleBlock(value, spec.PreambleEndTags)
			if strings.TrimSpace(value) == "" {
				return ""
			}
			break
		}
	}
	tags := make(map[string]struct{}, len(spec.BlockTags))
	for _, tag := range spec.BlockTags {
		tags[strings.ToLower(strings.TrimSpace(tag))] = struct{}{}
	}
	stripped := strings.TrimSpace(stripBlockTagsLinear(value, tags))
	bodies := extractTagBodiesLinear(stripped, spec.ExtractTag)
	if len(bodies) > 0 {
		if depth >= maxEnvelopeExtractDepth {
			return strings.TrimSpace(strings.Join(bodies, "\n\n"))
		}
		cleaned := make([]string, 0, len(bodies))
		for _, body := range bodies {
			if text := stripPromptWithSpec(spec, body, depth+1); text != "" {
				cleaned = append(cleaned, text)
			}
		}
		return strings.TrimSpace(strings.Join(cleaned, "\n\n"))
	}
	for _, tag := range spec.UnwrapTags {
		stripped = unwrapTagBodiesLinear(stripped, tag)
	}
	if len(spec.UnwrapTags) > 0 {
		stripped = stripBlockTagsLinear(stripped, tags)
	}
	return strings.TrimSpace(stripped)
}

func stripSenderPrefixes(text string) string {
	rest := strings.TrimLeftFunc(text, unicode.IsSpace)
	for {
		if len(rest) < 8 || rest[0] != '<' || !strings.EqualFold(rest[:7], "<sender") {
			return rest
		}
		next := rest[7]
		if next != '/' && !unicode.IsSpace(rune(next)) {
			return rest
		}
		end := strings.IndexByte(rest, '>')
		if end < 0 {
			return rest
		}
		tagText := strings.TrimSpace(rest[:end])
		if !strings.HasSuffix(tagText, "/") {
			return rest
		}
		rest = strings.TrimLeftFunc(rest[end+1:], unicode.IsSpace)
	}
}

func stripPreambleBlock(text string, endTags []string) string {
	for _, tag := range endTags {
		open := indexOpenTagFold(text, tag)
		if open < 0 {
			continue
		}
		if end := findElementEndLinear(text, open, tag); end >= 0 {
			return strings.TrimSpace(text[end:])
		}
		return ""
	}
	// Without an explicit end marker the whole prefix is instruction preamble.
	return ""
}

func asciiLowerByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

// indexASCIIFold locates an ASCII needle in text case-insensitively without
// changing byte offsets on multi-byte Unicode text.
func indexASCIIFold(text, needle string) int {
	if needle == "" {
		return 0
	}
	if len(needle) > len(text) {
		return -1
	}
	first := asciiLowerByte(needle[0])
	limit := len(text) - len(needle)
	for i := 0; i <= limit; i++ {
		if asciiLowerByte(text[i]) != first {
			continue
		}
		matched := true
		for j := 1; j < len(needle); j++ {
			if asciiLowerByte(text[i+j]) != asciiLowerByte(needle[j]) {
				matched = false
				break
			}
		}
		if matched {
			return i
		}
	}
	return -1
}

func indexOpenTagFold(text, tag string) int {
	needle := "<" + strings.TrimSpace(tag)
	if len(needle) <= 1 {
		return -1
	}
	offset := 0
	for offset < len(text) {
		index := indexASCIIFold(text[offset:], needle)
		if index < 0 {
			return -1
		}
		pos := offset + index
		after := pos + len(needle)
		if after >= len(text) {
			return pos
		}
		next := text[after]
		if next == '>' || next == '/' || next == ' ' || next == '\t' || next == '\n' || next == '\r' {
			return pos
		}
		offset = after
	}
	return -1
}

func findElementEndLinear(text string, openStart int, tag string) int {
	name, closing, selfClosing, tagEnd, ok := parseTagAt(text, openStart)
	target := strings.ToLower(strings.TrimSpace(tag))
	if !ok || name != target || closing || selfClosing {
		return -1
	}
	depth := 1
	cursor := tagEnd
	for cursor < len(text) {
		next := strings.IndexByte(text[cursor:], '<')
		if next < 0 {
			return -1
		}
		pos := cursor + next
		parsedName, parsedClosing, parsedSelf, end, parsedOK := parseTagAt(text, pos)
		if parsedOK && parsedName == target {
			if parsedClosing {
				depth--
				if depth == 0 {
					return end
				}
			} else if !parsedSelf {
				depth++
			}
		}
		cursor = end
		if !parsedOK {
			cursor = pos + 1
		}
	}
	return -1
}

func extractTagBodiesLinear(text, tag string) []string {
	target := strings.ToLower(strings.TrimSpace(tag))
	if target == "" || text == "" {
		return nil
	}
	var bodies []string
	cursor := 0
	for cursor < len(text) {
		next := strings.IndexByte(text[cursor:], '<')
		if next < 0 {
			break
		}
		pos := cursor + next
		name, closing, selfClosing, tagEnd, ok := parseTagAt(text, pos)
		if !ok {
			cursor = pos + 1
			continue
		}
		if closing || name != target {
			cursor = tagEnd
			continue
		}
		bodyStart := tagEnd
		if selfClosing {
			cursor = tagEnd
			continue
		}
		depth := 1
		scan := bodyStart
		bodyEnd := -1
		afterEnd := len(text)
		for scan < len(text) {
			nextOpen := strings.IndexByte(text[scan:], '<')
			if nextOpen < 0 {
				break
			}
			tagPos := scan + nextOpen
			innerName, innerClosing, innerSelf, innerEnd, innerOK := parseTagAt(text, tagPos)
			if !innerOK {
				scan = tagPos + 1
				continue
			}
			if innerName == target {
				if innerClosing {
					depth--
					if depth == 0 {
						bodyEnd = tagPos
						afterEnd = innerEnd
						break
					}
				} else if !innerSelf {
					depth++
				}
			}
			scan = innerEnd
		}
		if bodyEnd < 0 {
			break
		}
		bodies = append(bodies, text[bodyStart:bodyEnd])
		cursor = afterEnd
	}
	return bodies
}

func unwrapTagBodiesLinear(text, tag string) string {
	target := strings.ToLower(strings.TrimSpace(tag))
	if target == "" || text == "" {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	depth := 0
	cursor := 0
	for cursor < len(text) {
		next := strings.IndexByte(text[cursor:], '<')
		if next < 0 {
			b.WriteString(text[cursor:])
			break
		}
		pos := cursor + next
		b.WriteString(text[cursor:pos])
		name, closing, selfClosing, tagEnd, ok := parseTagAt(text, pos)
		if !ok {
			b.WriteByte(text[pos])
			cursor = pos + 1
			continue
		}
		if name == target {
			switch {
			case closing:
				if depth > 0 {
					depth--
					cursor = tagEnd
					continue
				}
			case !selfClosing:
				depth++
				cursor = tagEnd
				continue
			default:
				cursor = tagEnd
				continue
			}
		}
		b.WriteString(text[pos:tagEnd])
		cursor = tagEnd
	}
	return b.String()
}

func hasPrivateTagPrefix(text string, start int) bool {
	if start >= len(text) || text[start] != '<' {
		return false
	}
	j := start + 1
	if j < len(text) && text[j] == '/' {
		j++
	}
	const want = "private"
	if j+len(want) > len(text) || !strings.EqualFold(text[j:j+len(want)], want) {
		return false
	}
	after := j + len(want)
	return after >= len(text) || !isTagNameByte(text[after])
}

// stripPrivateTagsLinear unconditionally removes every <private>...</private>
// span (case-insensitive, optional attributes, nested) in strictly O(n) time.
// Non-private tags are never skipped over as atomic units (so outer attributes
// like `<span title="<private>">` cannot swallow an opening private marker),
// non-private closing tags never pop an open <private> block, and an unclosed
// <private> suppresses the remainder of the text rather than leaking it.
func stripPrivateTagsLinear(text string) string {
	if text == "" || !strings.Contains(strings.ToLower(text), "<private") {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	depth := 0
	cursor := 0
	for cursor < len(text) {
		if text[cursor] == '<' && hasPrivateTagPrefix(text, cursor) {
			name, closing, selfClosing, tagEnd, ok := parseTagAt(text, cursor)
			if ok && name == "private" {
				if closing {
					if depth > 0 {
						depth--
					}
				} else if !selfClosing {
					depth++
				}
				cursor = tagEnd
				continue
			}
		}
		if depth == 0 {
			b.WriteByte(text[cursor])
		}
		cursor++
	}
	return b.String()
}

func stripBlockTagsLinear(text string, tags map[string]struct{}) string {
	if len(tags) == 0 || text == "" {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	var stack []string
	counts := make(map[string]int, len(tags))
	cursor := 0
	for cursor < len(text) {
		if text[cursor] != '<' {
			if len(stack) == 0 {
				b.WriteByte(text[cursor])
			}
			cursor++
			continue
		}
		name, closing, selfClosing, tagEnd, ok := parseTagAt(text, cursor)
		if !ok {
			if len(stack) == 0 {
				b.WriteByte(text[cursor])
			}
			cursor++
			continue
		}
		if _, known := tags[name]; known {
			if closing {
				// O(1) guard against mismatched closing tags; each pushed tag is
				// popped at most once across the entire scan, keeping worst-case
				// runtime strictly O(n).
				if counts[name] > 0 {
					for len(stack) > 0 {
						top := stack[len(stack)-1]
						// Never let an outer closing tag prematurely pop an open
						// private block (defense in depth alongside stripPrivateTagsLinear).
						if top == "private" && name != "private" {
							break
						}
						stack = stack[:len(stack)-1]
						counts[top]--
						if top == name {
							break
						}
					}
				}
			} else if !selfClosing {
				stack = append(stack, name)
				counts[name]++
			}
			cursor = tagEnd
			continue
		}
		if len(stack) == 0 {
			b.WriteString(text[cursor:tagEnd])
		}
		cursor = tagEnd
	}
	return b.String()
}

func isTagNameByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-' || b == ':'
}

const maxTagHeaderBytes = 4096

// parseTagAt parses one angle-bracket tag at text[start:] in bounded O(1)
// (capped at maxTagHeaderBytes) so unclosed quotes or malformed text never
// degrade scanning to O(n^2).
func parseTagAt(text string, start int) (name string, closing, selfClosing bool, end int, ok bool) {
	if start < 0 || start >= len(text) || text[start] != '<' {
		return "", false, false, 0, false
	}
	limit := min(len(text), start+maxTagHeaderBytes)
	j := start + 1
	if j < limit && text[j] == '/' {
		closing = true
		j++
	}
	nameStart := j
	for j < limit && isTagNameByte(text[j]) {
		j++
	}
	if j == nameStart {
		return "", false, false, 0, false
	}
	name = strings.ToLower(text[nameStart:j])
	if name[0] >= '0' && name[0] <= '9' {
		return "", false, false, 0, false
	}
	lastNonSpace := byte(0)
	inSingle, inDouble := false, false
	for j < limit {
		ch := text[j]
		switch {
		case inSingle:
			if ch == '\'' {
				inSingle = false
			}
		case inDouble:
			if ch == '"' {
				inDouble = false
			}
		case ch == '\'':
			inSingle = true
		case ch == '"':
			inDouble = true
		case ch == '<':
			return "", false, false, 0, false
		case ch == '>':
			if lastNonSpace == '/' {
				selfClosing = true
			}
			return name, closing, selfClosing, j + 1, true
		}
		if !unicode.IsSpace(rune(ch)) {
			lastNonSpace = ch
		}
		j++
	}
	return "", false, false, 0, false
}

func indexFold(text, needle string) int {
	return indexASCIIFold(text, needle)
}

func hasPrefixFold(text, prefix string) bool {
	if len(text) < len(prefix) {
		return false
	}
	return strings.EqualFold(text[:len(prefix)], prefix)
}
