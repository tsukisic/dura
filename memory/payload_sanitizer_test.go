package memory

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeMemoryPayloadFoldsLockfileAndMinifiedArtifacts(t *testing.T) {
	t.Parallel()
	lockBody := "package-lock.json:\n{\n" +
		strings.Repeat("  \"node_modules/pkg-name\": {\"version\": \"1.2.3\", \"resolved\": \"https://registry.example/pkg.tgz\"},\n", 40) +
		"}\n"
	got := sanitizeMemoryPayload(lockBody)
	if !strings.Contains(got, "[omitted artifact: package-lock.json,") {
		t.Fatalf("lockfile block not folded:\n%s", got)
	}
	if strings.Contains(got, "node_modules/pkg-name") {
		t.Fatalf("lockfile body leaked:\n%s", got)
	}
	if len(got) >= len(lockBody)/4 {
		t.Fatalf("lockfile fold too weak: got %d bytes from %d", len(got), len(lockBody))
	}

	minified := "app.min.js:" + strings.Repeat("function a(){return b+c(d,e);}", 80)
	if len(minified) <= 2048 {
		t.Fatalf("fixture too short: %d", len(minified))
	}
	minOut := sanitizeMemoryPayload(minified)
	if !strings.Contains(minOut, "[omitted artifact: app.min.js,") {
		t.Fatalf("minified artifact not folded: %q", minOut)
	}
	if strings.Contains(minOut, "return b+c") {
		t.Fatalf("minified body leaked: %q", minOut)
	}

	// Long natural-language prose must not be misclassified as minified code.
	prose := strings.Repeat("这是一段正常的中文说明文字，用于验证不会被误判为压缩代码。", 80)
	if len(prose) <= 2048 {
		t.Fatalf("prose fixture too short: %d", len(prose))
	}
	proseOut := sanitizeMemoryPayload(prose)
	if proseOut != prose {
		t.Fatalf("natural language prose was modified (len %d -> %d)", len(prose), len(proseOut))
	}
}

func TestSanitizeMemoryPayloadFoldsBase64BlobsWithoutTouchingURLs(t *testing.T) {
	t.Parallel()
	payload := strings.Repeat("iVBORw0KGgoAAAANSUhEUg", 12)
	dataURI := "prefix data:image/png;base64," + payload + " suffix"
	got := sanitizeMemoryPayload(dataURI)
	wantSummary := fmt.Sprintf("[omitted base64 blob, %d chars]", len(payload))
	if !strings.Contains(got, wantSummary) {
		t.Fatalf("data URI not folded, want %q in:\n%s", wantSummary, got)
	}
	if strings.Contains(got, "iVBORw0KGgo") {
		t.Fatalf("data URI payload leaked:\n%s", got)
	}

	base64Chars := "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWZnaGlqa2xtbm9wcXJzdHV2d3h5ejAxMjM0NTY3ODkrLw"
	blob := strings.Repeat(base64Chars, 4) + "=="
	if len(blob) < 256 {
		t.Fatalf("base64 fixture too short: %d", len(blob))
	}
	blobOut := sanitizeMemoryPayload("token " + blob + "\nnext")
	if !strings.Contains(blobOut, fmt.Sprintf("[omitted base64 blob, %d chars]", len(blob))) {
		t.Fatalf("standalone base64 not folded:\n%s", blobOut)
	}

	longURL := "https://example.com/" + strings.Repeat("some/long/normal/path-segment_", 20)
	urlOut := sanitizeMemoryPayload(longURL)
	if strings.Contains(urlOut, "[omitted base64 blob") {
		t.Fatalf("normal URL was misclassified as base64: %s", urlOut)
	}
}

func TestSanitizeMemoryPayloadFoldsConsecutiveRepeatedLogs(t *testing.T) {
	t.Parallel()
	logs := strings.Join([]string{
		"2026-01-01T10:00:01Z ERROR connection refused",
		"2026-01-01T10:00:02Z ERROR connection refused",
		"2026-01-01T10:00:03Z ERROR connection refused",
		"2026-01-01T10:00:04Z ERROR connection refused",
		"2026-01-01T10:00:05Z ERROR connection refused",
		"12:00:01 warning: retrying",
		"12:00:02 warning: retrying",
		"12:00:03 warning: retrying",
		"12:00:04 warning: retrying",
	}, "\n")
	got := sanitizeMemoryPayload(logs)
	if !strings.Contains(got, "2026-01-01T10:00:01Z ERROR connection refused") {
		t.Fatalf("first log line missing:\n%s", got)
	}
	if !strings.Contains(got, "[... repeated 4 more times]") {
		t.Fatalf("ISO timestamp log run not folded:\n%s", got)
	}
	if !strings.Contains(got, "12:00:01 warning: retrying") ||
		!strings.Contains(got, "[... repeated 3 more times]") {
		t.Fatalf("clock timestamp log run not folded:\n%s", got)
	}
	if strings.Contains(got, "10:00:04Z ERROR") || strings.Contains(got, "12:00:04 warning") {
		t.Fatalf("repeated lines leaked:\n%s", got)
	}

	// Three repeats stay untouched.
	three := "same line\nsame line\nsame line"
	if out := sanitizeMemoryPayload(three); strings.Contains(out, "repeated") || out != three {
		t.Fatalf("3 repeats should not fold, got:\n%s", out)
	}
}

func TestTruncateHeadTailBytesUTF8AndBudget(t *testing.T) {
	t.Parallel()
	text := strings.Repeat("头部关键错误信息", 30) + strings.Repeat("中间冗余堆栈", 300) + strings.Repeat("尾部根因栈帧", 30)
	for _, maxBytes := range []int{128, 257, 600} {
		out := truncateHeadTailBytes(text, maxBytes)
		if len(out) > maxBytes {
			t.Fatalf("max=%d output len=%d exceeds budget", maxBytes, len(out))
		}
		if !utf8.ValidString(out) {
			t.Fatalf("max=%d output is not valid UTF-8", maxBytes)
		}
		if !strings.Contains(out, "[... truncated ") || !strings.Contains(out, " bytes ...]") {
			t.Fatalf("max=%d missing truncation marker:\n%s", maxBytes, out)
		}
		if !strings.Contains(out, "头部关键错误信息") || !strings.Contains(out, "尾部根因栈帧") {
			t.Fatalf("max=%d lost head or tail:\n%s", maxBytes, out)
		}
	}
	if got := truncateHeadTailBytes(text, len(text)); got != text {
		t.Fatal("short enough input should be returned unchanged")
	}
	small := truncateHeadTailBytes(text, 64)
	if small != truncateBytes(text, 64) {
		t.Fatalf("max < 128 must fall back to truncateBytes, got %q", small)
	}

	// Cutting across a multi-byte rune keeps valid UTF-8.
	emoji := strings.Repeat("👩‍💻轨", 400)
	for _, maxBytes := range []int{128, 131, 255} {
		out := truncateHeadTailBytes(emoji, maxBytes)
		if len(out) > maxBytes || !utf8.ValidString(out) {
			t.Fatalf("emoji max=%d len=%d valid=%v", maxBytes, len(out), utf8.ValidString(out))
		}
	}
}

func TestPrioritizeStage1BodiesFiveTiersAndSingleLineTruncation(t *testing.T) {
	t.Parallel()
	body := strings.Join([]string{
		"[session codex/sess-1] cwd=/repo",
		"turn 1 user: 人类决定保留五层预算",
		"turn 2 assistant: 助手最终结论",
		"turn 3 assistant [tools: bash]: ERROR exit status 1",
		"turn 4 assistant [tools: read_file]: 有正文的工具说明",
		"turn 5 assistant [tools: read_file]: ",
		"turn 6 tool [tools: bash]: 纯工具轨迹输出",
	}, "\n")
	got := prioritizeStage1Bodies([]string{body}, 1000)
	ordered := []string{
		"[session codex/sess-1]",
		"人类决定保留五层预算",
		"助手最终结论",
		"ERROR exit status 1",
		"有正文的工具说明",
		"纯工具轨迹输出",
	}
	last := -1
	for _, needle := range ordered {
		idx := strings.Index(got, needle)
		if idx < 0 {
			t.Fatalf("missing %q in packed output:\n%s", needle, got)
		}
		if idx <= last {
			t.Fatalf("tier ordering violated at %q:\n%s", needle, got)
		}
		last = idx
	}

	// Tier 5 is dropped when only tier 1 fits.
	tight := prioritizeStage1Bodies([]string{body}, 120)
	if !strings.Contains(tight, "人类决定保留五层预算") {
		t.Fatalf("tight budget dropped tier 1:\n%s", tight)
	}
	if strings.Contains(tight, "纯工具轨迹输出") {
		t.Fatalf("tight budget should drop tier 5 first:\n%s", tight)
	}

	// Single overlong line keeps both head and tail.
	longLine := "[session codex/s2] cwd=/repo\nturn 1 user: HEAD-DECISION " + strings.Repeat("细节", 200) + " TAIL-ERROR"
	truncated := prioritizeStage1Bodies([]string{longLine}, 220)
	if !strings.Contains(truncated, "HEAD-DECISION") || !strings.Contains(truncated, "TAIL-ERROR") {
		t.Fatalf("single overlong line lost head/tail:\n%s", truncated)
	}
	if !strings.Contains(truncated, "[... truncated ") {
		t.Fatalf("single overlong line missing truncation marker:\n%s", truncated)
	}
	if len(truncated) > 220 {
		t.Fatalf("packed output len=%d exceeds limit", len(truncated))
	}

	// Sanitization runs before budget packing.
	lockBody := "package-lock.json:\n" +
		strings.Repeat("  \"node_modules/pkg\": {\"version\": \"1.2.3\"},\n", 40)
	sanitized := prioritizeStage1Bodies([]string{lockBody}, 400)
	if !strings.Contains(sanitized, "[omitted artifact: package-lock.json,") {
		t.Fatalf("prioritize did not sanitize payload:\n%s", sanitized)
	}
	if strings.Contains(sanitized, "node_modules/pkg") {
		t.Fatalf("sanitized lockfile leaked:\n%s", sanitized)
	}
}

func TestRenderSessionSnippetSanitizesAndKeepsErrorTail(t *testing.T) {
	t.Parallel()
	lockArtifact := "package-lock.json:\n" +
		strings.Repeat("  \"node_modules/pkg\": {\"version\": \"1.2.3\"},\n", 40)
	errorSnippet := "HEAD-ERR " + strings.Repeat("中间堆栈 ", 220) + " TAIL-ERR"
	transcript := SessionTranscript{Agent: "codex", SessionID: "s1", Cwd: "/repo"}
	turns := []SessionTurn{{
		TurnSeq:      1,
		Role:         "assistant",
		Text:         "检查依赖\n" + lockArtifact,
		ErrorSnippet: errorSnippet,
	}}
	got := renderSessionSnippet(transcript, turns)
	if len(got) > sessionSnippetBytes {
		t.Fatalf("snippet len=%d exceeds %d", len(got), sessionSnippetBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("snippet is not valid UTF-8")
	}
	if !strings.Contains(got, "[omitted artifact: package-lock.json,") {
		t.Fatalf("turn text was not sanitized:\n%s", got)
	}
	if !strings.Contains(got, "HEAD-ERR") || !strings.Contains(got, "TAIL-ERR") {
		t.Fatalf("error head/tail lost:\n%s", got)
	}
	if !strings.Contains(got, "[... truncated ") {
		t.Fatalf("long error snippet missing head-tail truncation marker:\n%s", got)
	}
}
