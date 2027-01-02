package memory

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// sanitizeMemoryPayload deterministically strips bulky low-signal payloads from
// session transcripts and Stage 1 bodies before they are stored, rendered, or
// packed into a model prompt. It is linear in the input size, never uses a
// backtracking regex, and always returns valid UTF-8.
func sanitizeMemoryPayload(raw string) string {
	if raw == "" {
		return ""
	}
	text := strings.ToValidUTF8(raw, "\uFFFD")
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = stripPrivateTagsLinear(text)
	text = redactSecretPatterns(text)
	text = collapseBase64Blobs(text)
	lines := strings.Split(text, "\n")
	lines = collapseArtifactLines(lines)
	lines = collapseRepeatedLogLines(lines)
	return strings.Join(lines, "\n")
}

// redactSecretPatterns scrubs common credential/token shapes in linear O(n)
// time without backtracking regexes so neither tool arguments nor assistant
// logs persist raw secrets into memory.
func redactSecretPatterns(text string) string {
	if text == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(text))
	for i := 0; i < len(text); {
		// 1. URL embedded credentials: scheme://user:pass@host
		if text[i] == ':' && i+2 < len(text) && text[i+1] == '/' && text[i+2] == '/' {
			if end, ok := matchURLCredentials(text, i+3); ok {
				b.WriteString("://[redacted]@")
				i = end
				continue
			}
		}
		// 2. Authorization Bearer / Basic headers or tokens.
		if isWordStartAt(text, i) {
			if prefixLen, tokEnd, ok := matchAuthorizationHeaderSecret(text, i); ok {
				b.WriteString(text[i : i+prefixLen])
				b.WriteString("[redacted]")
				i = tokEnd
				continue
			}
			if prefixLen, tokEnd, ok := matchAuthSchemeSecret(text, i); ok {
				b.WriteString(text[i : i+prefixLen])
				b.WriteString("[redacted]")
				i = tokEnd
				continue
			}
			// 3. Well-known API key/token prefixes (sk-, ghp_, gho_, github_pat_, glpat-, xox*, AKIA, AIza).
			if tokEnd, ok := matchKnownSecretPrefix(text, i); ok {
				b.WriteString("[redacted secret]")
				i = tokEnd
				continue
			}
			// 4. Sensitive key=value / "key": "value" assignments.
			if valStart, valEnd, ok := matchSecretKeyValue(text, i); ok {
				b.WriteString(text[i:valStart])
				b.WriteString("[redacted]")
				i = valEnd
				continue
			}
		}
		b.WriteByte(text[i])
		i++
	}
	return b.String()
}

func isWordChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '_'
}

func isWordStartAt(s string, i int) bool {
	if i == 0 {
		return true
	}
	return !isWordChar(s[i-1])
}

func isSecretTokenByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' ||
		c == '+' || c == '/' || c == '=' || c == '~'
}

func matchURLCredentials(text string, start int) (int, bool) {
	// Scan at most 256 bytes for user:pass@ before any path/whitespace delimiter.
	limit := min(len(text), start+256)
	colon := -1
	for j := start; j < limit; j++ {
		c := text[j]
		if c == '@' {
			if colon > start && j > colon+1 {
				return j + 1, true
			}
			return 0, false
		}
		if c == '/' || c == '?' || c == '#' || c == ' ' || c == '\t' || c == '\n' || c == '"' || c == '\'' {
			return 0, false
		}
		if c == ':' && colon < 0 {
			colon = j
		}
	}
	return 0, false
}

func matchAuthorizationHeaderSecret(text string, start int) (prefixLen, end int, ok bool) {
	const header = "authorization"
	if !hasFoldPrefix(text[start:], header) {
		return 0, 0, false
	}
	j := start + len(header)
	if j < len(text) && isWordChar(text[j]) {
		return 0, 0, false
	}
	if j+1 < len(text) && text[j] == '\\' && (text[j+1] == '"' || text[j+1] == '\'') {
		j += 2
	} else if j < len(text) && (text[j] == '"' || text[j] == '\'') {
		j++
	}
	for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
		j++
	}
	if j >= len(text) || (text[j] != ':' && text[j] != '=') {
		return 0, 0, false
	}
	j++
	for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
		j++
	}
	if j+1 < len(text) && text[j] == '\\' && (text[j+1] == '"' || text[j+1] == '\'') {
		j += 2
	} else if j < len(text) && (text[j] == '"' || text[j] == '\'') {
		j++
	}
	for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
		j++
	}
	for _, scheme := range []string{"Bearer ", "Basic "} {
		if !hasFoldPrefix(text[j:], scheme) {
			continue
		}
		k := j + len(scheme)
		for k < len(text) && (text[k] == ' ' || text[k] == '\t') {
			k++
		}
		tokStart := k
		for k < len(text) && isSecretTokenByte(text[k]) {
			k++
		}
		tok := text[tokStart:k]
		if len(tok) >= 1 && !strings.EqualFold(tok, "redacted") {
			return tokStart - start, k, true
		}
	}
	return 0, 0, false
}

func matchAuthSchemeSecret(text string, start int) (prefixLen, end int, ok bool) {
	for _, scheme := range []string{"Bearer ", "Basic "} {
		if !hasFoldPrefix(text[start:], scheme) {
			continue
		}
		j := start + len(scheme)
		for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
			j++
		}
		tokStart := j
		for j < len(text) && isSecretTokenByte(text[j]) {
			j++
		}
		tok := text[tokStart:j]
		if len(tok) >= 8 && !strings.EqualFold(tok, "redacted") {
			return tokStart - start, j, true
		}
	}
	return 0, 0, false
}

func matchKnownSecretPrefix(text string, start int) (int, bool) {
	rest := text[start:]
	prefixes := []struct {
		prefix string
		minLen int
	}{
		{"github_pat_", 24},
		{"sk-ant-", 20},
		{"sk-proj-", 20},
		{"glpat-", 16},
		{"ghp_", 20},
		{"gho_", 20},
		{"ghu_", 20},
		{"ghs_", 20},
		{"xoxb-", 20},
		{"xoxp-", 20},
		{"xoxa-", 20},
		{"xoxr-", 20},
		{"AIza", 24},
		{"AKIA", 20},
		{"sk-", 20},
	}
	for _, spec := range prefixes {
		if !strings.HasPrefix(rest, spec.prefix) {
			continue
		}
		j := start + len(spec.prefix)
		for j < len(text) && isSecretTokenByte(text[j]) {
			j++
		}
		if j-start >= spec.minLen {
			return j, true
		}
	}
	return 0, false
}

var secretAssignmentKeys = []struct {
	key             string
	requireNonDigit bool
}{
	{"client_secret", false},
	{"refresh_token", false},
	{"access_token", false},
	{"private_key", false},
	{"auth_token", false},
	{"secret_key", false},
	{"password", false},
	{"api_key", false},
	{"apikey", false},
	{"passwd", false},
	{"secret", false},
	{"token", true},
}

func matchSecretKeyValue(text string, start int) (valStart, valEnd int, ok bool) {
	rest := text[start:]
	matchedKey := ""
	requireNonDigit := false
	for _, spec := range secretAssignmentKeys {
		if !hasFoldPrefix(rest, spec.key) {
			continue
		}
		kLen := len(spec.key)
		if start+kLen < len(text) {
			next := text[start+kLen]
			if (next >= 'a' && next <= 'z') || (next >= 'A' && next <= 'Z') ||
				(next >= '0' && next <= '9') || next == '_' {
				continue
			}
		}
		matchedKey = spec.key
		requireNonDigit = spec.requireNonDigit
		break
	}
	if matchedKey == "" {
		return 0, 0, false
	}
	j := start + len(matchedKey)
	if j+1 < len(text) && text[j] == '\\' && (text[j+1] == '"' || text[j+1] == '\'') {
		j += 2
	} else if j < len(text) && (text[j] == '"' || text[j] == '\'') {
		j++
	}
	for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
		j++
	}
	if j >= len(text) || (text[j] != '=' && text[j] != ':') {
		return 0, 0, false
	}
	sep := text[j]
	j++
	for j < len(text) && (text[j] == ' ' || text[j] == '\t') {
		j++
	}
	if j >= len(text) {
		return 0, 0, false
	}
	var quote byte
	escapedQuote := false
	if j+1 < len(text) && text[j] == '\\' && (text[j+1] == '"' || text[j+1] == '\'') {
		quote = text[j+1]
		escapedQuote = true
		j += 2
	} else if text[j] == '"' || text[j] == '\'' {
		quote = text[j]
		j++
	}
	vStart := j
	if quote != 0 {
		limit := min(len(text), vStart+512)
		if escapedQuote {
			for j < limit && text[j] != '\n' {
				if text[j] == '\\' {
					bs := j
					for bs < limit && text[bs] == '\\' {
						bs++
					}
					slashCount := bs - j
					if bs < limit && text[bs] == quote {
						if slashCount == 1 {
							break
						}
						j = bs + 1
						continue
					}
					j = bs
					continue
				}
				if text[j] == quote {
					break
				}
				j++
			}
		} else {
			for j < limit && text[j] != quote && text[j] != '\n' {
				if text[j] == '\\' && j+1 < limit && text[j+1] != '\n' {
					j += 2
					continue
				}
				j++
			}
		}
	} else {
		for j < len(text) {
			c := text[j]
			if c == ' ' || c == '\t' || c == '\n' || c == ',' || c == ';' ||
				c == ')' || c == ']' || c == '}' || c == '"' || c == '\'' || c == '&' {
				break
			}
			j++
		}
	}
	val := text[vStart:j]
	if val == "" || isBenignSecretPlaceholder(val) {
		return 0, 0, false
	}
	if requireNonDigit && sep == ':' && quote == 0 {
		// Avoid false positives on prose like "token: 120" or "token: ok".
		if len(val) < 8 || isAllDigits(val) {
			return 0, 0, false
		}
	}
	return vStart, j, true
}

func isBenignSecretPlaceholder(val string) bool {
	lower := strings.ToLower(strings.TrimSpace(val))
	switch lower {
	case "", "null", "none", "nil", "true", "false", "redacted", "[redacted]", "<redacted>", "***":
		return true
	}
	return false
}

func isAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

// collapseBase64Blobs replaces data URIs and long high-entropy base64 runs
// while leaving ordinary URLs, paths, and prose untouched.
func collapseBase64Blobs(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	for i := 0; i < len(text); {
		if hasFoldPrefix(text[i:], "data:") {
			if payloadLen, end, ok := matchDataURIBase64(text, i); ok {
				fmt.Fprintf(&b, "[omitted base64 blob, %d chars]", payloadLen)
				i = end
				continue
			}
		}
		if isBase64Char(text[i]) {
			start := i
			for i < len(text) && isBase64Char(text[i]) {
				i++
			}
			run := text[start:i]
			if looksLikeBase64Blob(run, text, start, i) {
				fmt.Fprintf(&b, "[omitted base64 blob, %d chars]", len(run))
			} else {
				b.WriteString(run)
			}
			continue
		}
		b.WriteByte(text[i])
		i++
	}
	return b.String()
}

func hasFoldPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

func hasFoldSuffix(s, suffix string) bool {
	return len(s) >= len(suffix) && strings.EqualFold(s[len(s)-len(suffix):], suffix)
}

// matchDataURIBase64 recognizes data:<mime>;base64,<payload> starting at index.
func matchDataURIBase64(text string, start int) (payloadLen, end int, ok bool) {
	limit := min(len(text), start+256)
	comma := -1
	for i := start + len("data:"); i < limit; i++ {
		c := text[i]
		if c == ',' {
			comma = i
			break
		}
		if c == ' ' || c == '\t' || c == '\n' || c == '"' || c == '\'' {
			return 0, 0, false
		}
	}
	if comma < 0 || comma-start < len("data:;base64") {
		return 0, 0, false
	}
	if !strings.HasSuffix(strings.ToLower(text[start:comma]), ";base64") {
		return 0, 0, false
	}
	j := comma + 1
	for j < len(text) && isBase64Char(text[j]) {
		j++
	}
	payloadLen = j - (comma + 1)
	if payloadLen == 0 {
		return 0, 0, false
	}
	return payloadLen, j, true
}

func isBase64Char(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') || c == '+' || c == '/' || c == '='
}

func looksLikeBase64Blob(run, full string, start, end int) bool {
	if len(run) < 256 {
		return false
	}
	// '=' padding may only appear at the end and at most twice.
	for idx := 0; idx < len(run); idx++ {
		if run[idx] == '=' && idx < len(run)-2 {
			return false
		}
	}
	if strings.Count(run, "=") > 2 {
		return false
	}
	// Avoid path/URL tokens adjacent to path punctuation.
	if start > 0 {
		prev := full[start-1]
		if strings.ContainsRune("/._-", rune(prev)) {
			return false
		}
		if prev == ':' {
			prefix := full[max(0, start-7) : start-1]
			if !hasFoldSuffix(prefix, "base64") && !hasFoldSuffix(prefix, "blob") {
				return false
			}
		}
	}
	if end < len(full) && strings.ContainsRune("/._-:", rune(full[end])) {
		return false
	}
	distinct := make(map[byte]struct{}, 32)
	var upper, lower, digit bool
	digitCount := 0
	for i := 0; i < len(run); i++ {
		c := run[i]
		distinct[c] = struct{}{}
		switch {
		case c >= 'A' && c <= 'Z':
			upper = true
		case c >= 'a' && c <= 'z':
			lower = true
		case c >= '0' && c <= '9':
			digit = true
			digitCount++
		}
	}
	if !upper || !lower || !digit {
		return false
	}
	if len(distinct) < 16 || digitCount < 4 {
		return false
	}
	// A long path made only of slashes and alphanumerics without padding or
	// high character diversity is far more likely an English path than base64.
	if !strings.ContainsAny(run, "+=") && len(distinct) < 24 {
		return false
	}
	return true
}

func collapseArtifactLines(lines []string) []string {
	out := make([]string, 0, len(lines))
	for i := 0; i < len(lines); {
		line := lines[i]
		if len(line) > 2048 && !isNaturalLanguageLine(line) && !isTranscriptBoundaryLine(line) {
			name := detectArtifactName(line)
			if name == "" {
				name = "minified-line"
			}
			out = append(out, fmt.Sprintf("[omitted artifact: %s, %d bytes]", name, len(line)))
			i++
			continue
		}
		if !isTranscriptBoundaryLine(line) {
			if name := detectArtifactName(line); name != "" && (isArtifactHeaderLine(line, name) || isStrictArtifactBodyLine(line)) {
				blockBytes := len(line)
				structuredLines := 0
				if isStrictArtifactBodyLine(line) {
					structuredLines++
				}
				j := i + 1
				for j < len(lines) && j-i <= 400 {
					next := lines[j]
					if strings.TrimSpace(next) == "" || isTranscriptBoundaryLine(next) {
						break
					}
					if !isStrictArtifactBodyLine(next) {
						break
					}
					structuredLines++
					blockBytes += 1 + len(next)
					j++
				}
				if blockBytes >= 256 && ((j-i >= 2 && structuredLines >= 2) || (len(line) >= 512 && !isNaturalLanguageLine(line))) {
					out = append(out, fmt.Sprintf("[omitted artifact: %s, %d bytes]", name, blockBytes))
					i = j
					continue
				}
			}
		}
		out = append(out, line)
		i++
	}
	return out
}

func isTranscriptBoundaryLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return false
	}
	if strings.HasPrefix(trimmed, "[session ") || strings.HasPrefix(trimmed, "(turns ") {
		return true
	}
	// Match "<optional ISO timestamp> turn <N> <user|assistant|tool>..."
	rest := trimmed
	if len(rest) >= 17 && rest[4] == '-' && rest[7] == '-' && rest[10] == 'T' && rest[16] == 'Z' {
		if len(rest) > 17 && rest[17] == ' ' {
			rest = rest[18:]
		}
	}
	if !strings.HasPrefix(rest, "turn ") {
		return false
	}
	rest = rest[len("turn "):]
	digits := 0
	for digits < len(rest) && rest[digits] >= '0' && rest[digits] <= '9' {
		digits++
	}
	if digits == 0 || digits >= len(rest) || rest[digits] != ' ' {
		return false
	}
	after := rest[digits+1:]
	return strings.HasPrefix(after, "user:") ||
		strings.HasPrefix(after, "assistant:") ||
		strings.HasPrefix(after, "assistant [tools:") ||
		strings.HasPrefix(after, "tool:") ||
		strings.HasPrefix(after, "tool [tools:")
}

func isArtifactHeaderLine(line, name string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return false
	}
	for _, prefix := range []string{"diff --git ", "+++ ", "--- ", "=== ", "@@ ", "File:", "Path:"} {
		if strings.HasPrefix(trimmed, prefix) {
			return true
		}
	}
	// Standalone filename / path header like "package-lock.json:" or "src/app.min.js:".
	clean := strings.TrimRight(trimmed, ":")
	if clean == name || strings.HasSuffix(clean, "/"+name) {
		return !strings.ContainsAny(clean, " \t")
	}
	return false
}

func isStrictArtifactBodyLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || isTranscriptBoundaryLine(line) {
		return false
	}
	if trimmed == "{" || trimmed == "}" || trimmed == "}," || trimmed == "[" || trimmed == "]" || trimmed == "]," {
		return true
	}
	// Indented JSON / YAML / lockfile entry lines.
	if len(line)-len(strings.TrimLeft(line, " \t")) >= 2 {
		if strings.ContainsAny(trimmed, "{}[]\"'=:;") {
			return true
		}
	}
	// go.sum / lockfile checksum & integrity lines (e.g. "module v1.2.3 h1:...").
	if strings.Contains(trimmed, " h1:") || strings.Contains(trimmed, "sha512-") ||
		strings.Contains(trimmed, "sha256-") || strings.Contains(trimmed, "/go.mod h1:") {
		return true
	}
	// Diff hunk / structured JSON key-value lines without prose spaces.
	if strings.HasPrefix(trimmed, "\"") && strings.Contains(trimmed, "\":") {
		return true
	}
	if (strings.HasPrefix(trimmed, "+") || strings.HasPrefix(trimmed, "-")) &&
		strings.ContainsAny(trimmed, "{}[]\"'=:") && !isNaturalLanguageLine(trimmed) {
		return true
	}
	return false
}

var artifactLockNames = []string{
	"package-lock.json",
	"pnpm-lock.yaml",
	"yarn.lock",
	"Cargo.lock",
	"go.sum",
	"uv.lock",
	"poetry.lock",
}

func detectArtifactName(line string) string {
	for _, name := range artifactLockNames {
		if strings.Contains(line, name) {
			return name
		}
	}
	for _, suffix := range []string{".min.js", ".min.css", ".map"} {
		if idx := strings.Index(line, suffix); idx >= 0 {
			end := idx + len(suffix)
			start := idx
			for start > 0 && isFileTokenChar(line[start-1]) {
				start--
			}
			token := line[start:end]
			if slash := strings.LastIndex(token, "/"); slash >= 0 {
				token = token[slash+1:]
			}
			if token != "" {
				return token
			}
			return strings.TrimPrefix(suffix, ".")
		}
	}
	return ""
}

func isFileTokenChar(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' || c == '/'
}

// isNaturalLanguageLine distinguishes prose from minified code or structured
// dumps without any regex.
func isNaturalLanguageLine(line string) bool {
	runes := 0
	lettersSpaces := 0
	codePunct := 0
	for _, r := range line {
		runes++
		switch {
		case unicode.IsLetter(r) || unicode.IsSpace(r):
			lettersSpaces++
		case strings.ContainsRune("{}[]<>;=\"'`\\", r):
			codePunct++
		}
	}
	if runes == 0 {
		return true
	}
	if codePunct*20 > runes {
		return false
	}
	return lettersSpaces*100 >= runes*80
}

func collapseRepeatedLogLines(lines []string) []string {
	if len(lines) < 4 {
		return lines
	}
	out := make([]string, 0, len(lines))
	flush := func(runLines []string) {
		if len(runLines) >= 4 {
			out = append(out, runLines[0], fmt.Sprintf("[... repeated %d more times]", len(runLines)-1))
			return
		}
		out = append(out, runLines...)
	}
	var runLines []string
	prevKey := ""
	for _, line := range lines {
		key := normalizeRepeatedLogLine(line)
		if key != "" && key == prevKey {
			runLines = append(runLines, line)
			continue
		}
		if len(runLines) > 0 {
			flush(runLines)
		}
		runLines = []string{line}
		if key == "" {
			prevKey = ""
		} else {
			prevKey = key
		}
	}
	if len(runLines) > 0 {
		flush(runLines)
	}
	return out
}

func normalizeRepeatedLogLine(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}
	trimmed = stripLeadingLogTimestamp(trimmed)
	return strings.TrimSpace(trimmed)
}

func stripLeadingLogTimestamp(s string) string {
	// ISO 8601: YYYY-MM-DD[T ]HH:MM:SS[.frac][Z|±HH:MM]
	if len(s) >= 19 && isDigitByte(s[0]) && isDigitByte(s[1]) && isDigitByte(s[2]) && isDigitByte(s[3]) &&
		s[4] == '-' && isDigitByte(s[5]) && isDigitByte(s[6]) && s[7] == '-' &&
		isDigitByte(s[8]) && isDigitByte(s[9]) && (s[10] == 'T' || s[10] == 't' || s[10] == ' ') &&
		isDigitByte(s[11]) && isDigitByte(s[12]) && s[13] == ':' &&
		isDigitByte(s[14]) && isDigitByte(s[15]) && s[16] == ':' &&
		isDigitByte(s[17]) && isDigitByte(s[18]) {
		end := 19
		if end+1 < len(s) && s[end] == '.' && isDigitByte(s[end+1]) {
			end++
			for end < len(s) && isDigitByte(s[end]) {
				end++
			}
		}
		if end < len(s) && (s[end] == 'Z' || s[end] == 'z') {
			end++
		} else if end+5 < len(s) && (s[end] == '+' || s[end] == '-') &&
			isDigitByte(s[end+1]) && isDigitByte(s[end+2]) && s[end+3] == ':' &&
			isDigitByte(s[end+4]) && isDigitByte(s[end+5]) {
			end += 6
		}
		if end == len(s) || s[end] == ' ' || s[end] == '\t' {
			return strings.TrimLeft(s[end:], " \t")
		}
	}
	// Clock time: HH:MM:SS[.frac]
	if len(s) >= 8 && isDigitByte(s[0]) && isDigitByte(s[1]) && s[2] == ':' &&
		isDigitByte(s[3]) && isDigitByte(s[4]) && s[5] == ':' &&
		isDigitByte(s[6]) && isDigitByte(s[7]) {
		end := 8
		if end+1 < len(s) && s[end] == '.' && isDigitByte(s[end+1]) {
			end++
			for end < len(s) && isDigitByte(s[end]) {
				end++
			}
		}
		if end == len(s) || s[end] == ' ' || s[end] == '\t' {
			return strings.TrimLeft(s[end:], " \t")
		}
	}
	return s
}

func isDigitByte(c byte) bool {
	return c >= '0' && c <= '9'
}

// truncateHeadTailBytes keeps the head (~60%), a marker with the omitted byte
// count, and the tail (~30%) of text while guaranteeing valid UTF-8 and a final
// byte length <= maxBytes. Very small budgets fall back to truncateBytes.
func truncateHeadTailBytes(text string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	text = strings.ToValidUTF8(text, "\uFFFD")
	if len(text) <= maxBytes {
		return text
	}
	if maxBytes < 128 {
		return truncateBytes(text, maxBytes)
	}
	headBudget := maxBytes * 60 / 100
	tailBudget := maxBytes * 30 / 100
	for range 8 {
		head := validPrefix(text, headBudget)
		tail := validSuffix(text, tailBudget)
		omitted := len(text) - len(head) - len(tail)
		if omitted < 0 {
			omitted = 0
		}
		marker := fmt.Sprintf("\n[... truncated %d bytes ...]\n", omitted)
		out := head + marker + tail
		if len(out) <= maxBytes {
			return out
		}
		excess := len(out) - maxBytes
		if tailBudget > excess {
			tailBudget -= excess
		} else {
			excess -= tailBudget
			tailBudget = 0
			if headBudget > excess {
				headBudget -= excess
			} else {
				headBudget = 0
			}
		}
	}
	// Degenerate fallback for pathological inputs: still valid UTF-8 and bounded.
	return truncateBytes(text, maxBytes)
}

func validPrefix(text string, budget int) string {
	if budget >= len(text) {
		return text
	}
	if budget <= 0 {
		return ""
	}
	cut := budget
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

func validSuffix(text string, budget int) string {
	if budget >= len(text) {
		return text
	}
	if budget <= 0 {
		return ""
	}
	start := len(text) - budget
	for start < len(text) && !utf8.RuneStart(text[start]) {
		start++
	}
	return text[start:]
}
