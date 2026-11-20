package tui

import (
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/agent"
)

func TestMarkdownTranscriptRoles(t *testing.T) {
	colors := themePalette(map[string]string{"text": "250", "accent": "33", "userMessageText": "214", "toolOutput": "70"})
	transcript := newTranscript()
	source := "## Header\n\n**strong** and *emphasis*\n\n> See [docs](https://example.com).\n\n3. first\n   - nested\n\n| Name | Owner |\n| --- | --- |\n| parse | loader |\n\n~~~go\nfunc main() { println(\"ok\") }\n~~~"
	content := []agent.Block{{Type: "text", Text: source}}
	transcript.complete("user", agent.Message{Role: "user", Content: content})
	transcript.complete("assistant", agent.Message{Role: "assistant", Content: content})
	transcript.complete("tool", agent.Message{Role: "tool", ToolCallID: "call", Content: content})

	lines := transcript.renderRange(0, len(transcript.rows), true, 80, false, true, colors, nil, "")
	for _, line := range lines {
		if ansi.StringWidth(line) > 80 {
			t.Fatalf("overflow: %q", line)
		}
	}
	rendered := strings.Join(lines, "\n")
	plain := ansi.Strip(rendered)
	for _, want := range []string{
		"❯ ## Header", "✓ Tool\n  └ ## Header", "• Header",
		"│ See docs.", "3. first\n     • nested",
		"┌", "┬", "┐", "│ parse │ loader │", "func main() { println(\"ok\") }",
	} {
		if !strings.Contains(plain, want) {
			t.Errorf("missing %q in %q", want, plain)
		}
	}
	for _, fragment := range []string{
		colors.heading.Render("Header"),
		colors.text.Bold(true).Render("strong"),
		colors.text.Italic(true).Render("emphasis"),
		colors.text.Foreground(colors.link.GetForeground()).Render("docs"),
		lipgloss.NewStyle().Foreground(lipgloss.Color("33")).Bold(true).Render("func"),
		lipgloss.NewStyle().Foreground(lipgloss.Color("2")).Render("\"ok\""),
		colors.user.Render("❯ ## Header" + strings.Repeat(" ", 69)),
	} {
		if !strings.Contains(rendered, fragment) {
			t.Errorf("missing styled fragment %q", fragment)
		}
	}
	if strings.Count(rendered, ansi.SetHyperlink("https://example.com")) != 1 {
		t.Fatal("expected only the assistant's Markdown link to be active")
	}
}

func TestMarkdownUnicodeWrap(t *testing.T) {
	plain := lipgloss.NewStyle()
	for _, item := range []struct {
		input string
		width int
		want  []string
	}{
		{"terminal window and we can", 17, []string{"terminal window", "and we can"}},
		{"中文标点。后续", 8, []string{"中文标", "点。后续"}},
		{"a👩‍💻éz", 2, []string{"a", "👩‍💻", "éz"}},
		{"    hello there", 5, []string{"    ", "hello", "there"}},
		{"abcdefgh", 3, []string{"abc", "def", "gh"}},
		{"a\n\nb", 3, []string{"a", "", "b"}},
		{"中文", 1, []string{"…", "…"}},
	} {
		if got := wrapText(item.input, item.width, plain); !slices.Equal(got, item.want) {
			t.Errorf("wrapText(%q, %d) = %q, want %q", item.input, item.width, got, item.want)
		}
	}
	got := renderMarkdown("terminal **win**dow and we can", 17, themePalette(nil), "")
	for i := range got {
		got[i] = ansi.Strip(got[i])
	}
	if want := []string{"terminal window", "and we can"}; !slices.Equal(got, want) {
		t.Errorf("styled word wrapped as %q, want %q", got, want)
	}
}

func TestMarkdownNarrowTableAndCode(t *testing.T) {
	colors := themePalette(nil)
	source := "| Key | Value |\n| --- | --- |\n| a | 中文标点。 | plus |\n\n~~~unknownlang\n   code here\n~~~"
	for width := 1; width <= 20; width++ {
		lines := renderMarkdown(source, width, colors, "")
		for _, line := range lines {
			if ansi.StringWidth(line) > width {
				t.Fatalf("width %d: %q", width, line)
			}
		}
	}
	plain := ansi.Strip(strings.Join(renderMarkdown(source, 10, colors, ""), "\n"))
	for _, want := range []string{"Key: a", "Value: 中\n文标点。", "   code he\nre"} {
		if !strings.Contains(plain, want) {
			t.Errorf("missing %q in %q", want, plain)
		}
	}
}

func TestMarkdownLinkTargets(t *testing.T) {
	source := "[absolute](</tmp/中文 file.go>) [sibling](../README.md#L2) " +
		"[direct](Makefile) [nested](src/main.go) [dot](./notes.md) " +
		"[local](file://localhost/tmp/README.md) [query](https://[::1]/?x=月&amp;y=2) " +
		"https://example.com/a/path?query=kept"
	got := strings.Join(renderMarkdown(source, 100, themePalette(nil), "/workspace/project"), "\n")
	for target, label := range map[string]string{
		"file:///tmp/%E4%B8%AD%E6%96%87%20file.go": "absolute",
		"file:///workspace/README.md#L2":           "sibling",
		"file:///workspace/project/Makefile":       "direct",
		"file:///workspace/project/src/main.go":    "nested",
		"file:///workspace/project/notes.md":       "dot",
		"file:///tmp/README.md":                    "local",
		"https://[::1]/?x=%E6%9C%88&y=2":           "query",
		"https://example.com/a/path?query=kept":    "example.com/a/path…",
	} {
		_, tail, ok := strings.Cut(got, ansi.SetHyperlink(target))
		linked, _, closed := strings.Cut(tail, ansi.ResetHyperlink())
		if !ok || !closed || ansi.Strip(linked) != label {
			t.Errorf("target %q should link label %q, got %q", target, label, linked)
		}
	}
}

func TestMarkdownLinkWrapAndTable(t *testing.T) {
	colors := themePalette(map[string]string{"text": "250", "accent": "220"})
	const url = "https://example.com"
	const source = "| [Ref](./refs.md) | Other |\n| --- | --- |\n| [**Strong**and*italic*](https://example.com) | plain |"
	for _, width := range []int{10, 80} {
		lines := renderMarkdown(source, width, colors, "/workspace")
		var label, header strings.Builder
		for _, line := range lines {
			if ansi.StringWidth(line) > width {
				t.Fatalf("width %d: %q", width, line)
			}
			for _, link := range []struct {
				target string
				label  *strings.Builder
			}{{url, &label}, {"file:///workspace/refs.md", &header}} {
				_, tail, found := strings.Cut(line, ansi.SetHyperlink(link.target))
				if !found {
					continue
				}
				linked, _, closed := strings.Cut(tail, ansi.ResetHyperlink())
				if !closed {
					t.Fatalf("link not closed on same row: %q", line)
				}
				link.label.WriteString(ansi.Strip(linked))
			}
		}
		if label.String() != "Stronganditalic" || header.String() != "Ref" {
			t.Errorf("width %d: linked labels %q and %q", width, label.String(), header.String())
		}
		if width == 80 {
			rendered := strings.Join(lines, "\n")
			style := colors.text.Foreground(colors.link.GetForeground())
			for _, part := range []string{style.Bold(true).Render("Strong"), style.Italic(true).Render("italic")} {
				if !strings.Contains(rendered, part) {
					t.Errorf("missing link style %q in %q", part, rendered)
				}
			}
		}
	}
}

func TestMarkdownStreamAndTerminalSafety(t *testing.T) {
	colors := themePalette(nil)
	transcript := newTranscript()
	source := "## Streaming\n\n**word**\n\n[docs](https://example.com)\n\n" +
		"before\x1b]52;c;clipboard\x07after &#27;[1m &#x9b;2J " +
		"<span>&#x1b;[31m</span> [unsafe](javascript:alert(1)) " +
		"[entity](<https://example.com/&#x1b;]) " +
		"[encoded](https://example.com/%1B)\n\n~~~go\nfunc main() {}\n~~~"
	allowed := regexp.MustCompile("\x1b\\[[0-9;:]*m|\x1b]8;;[!-~]*\x07")
	for _, char := range source {
		transcript.delta(agent.Block{Type: "text", Text: string(char)})
		rendered := strings.Join(transcript.renderRange(0, len(transcript.rows), true, 34, false, true, colors, nil, ""), "\n")
		for _, r := range allowed.ReplaceAllString(rendered, "") {
			if r != '\n' && unicode.IsControl(r) {
				t.Fatalf("unexpected terminal control %U in %q", r, rendered)
			}
		}
	}
	streaming := transcript.renderRange(0, len(transcript.rows), true, 34, false, true, colors, nil, "")
	transcript.complete("assistant", agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: source}}})
	completed := transcript.renderRange(0, len(transcript.rows), true, 34, false, true, colors, nil, "")
	if !slices.Equal(streaming, completed) {
		t.Fatalf("stream differs from completed render")
	}
	rendered := strings.Join(completed, "\n")
	withoutValidLink := strings.ReplaceAll(strings.ReplaceAll(rendered, ansi.SetHyperlink("https://example.com"), ""), ansi.ResetHyperlink(), "")
	if strings.Contains(withoutValidLink, "\x1b]8;") {
		t.Errorf("unexpected link target: %q", rendered)
	}
	plain := ansi.Strip(rendered)
	if strings.Contains(plain, "clipboard") || !strings.Contains(plain, "beforeafter") {
		t.Errorf("OSC payload was not removed: %q", plain)
	}
}

func TestMarkdownCacheWidthThemeAndDirectory(t *testing.T) {
	source := "## Cache width and theme [file](README.md)"
	blue := themePalette(map[string]string{"accent": "33"})
	yellow := themePalette(map[string]string{"accent": "220"})
	wideBlue := assistantMarkdown(source, 80, blue, false, "/first")
	narrowBlue := assistantMarkdown(source, 8, blue, false, "/first")
	wideYellow := assistantMarkdown(source, 80, yellow, false, "/first")
	if len(narrowBlue) <= len(wideBlue) || slices.Equal(wideBlue, wideYellow) {
		t.Fatalf("cache reused completed output between widths or themes")
	}
	if got := assistantMarkdown(source, 80, blue, false, "/first"); !slices.Equal(got, wideBlue) {
		t.Fatalf("cache hit changed rendering")
	}
	other := strings.Join(assistantMarkdown(source, 80, blue, false, "/second"), "\n")
	if !strings.Contains(other, ansi.SetHyperlink("file:///second/README.md")) {
		t.Fatalf("cache reused a target from another directory: %q", other)
	}
}

func BenchmarkMarkdownTranscript(b *testing.B) {
	source := strings.Repeat("A streaming paragraph with **emphasis** and 中文标点。\n", 1200)
	colors := themePalette(nil)
	for _, streaming := range []bool{true, false} {
		name := "completed"
		if streaming {
			name = "streaming"
		}
		b.Run(name, func(b *testing.B) {
			assistantMarkdown(source, 80, colors, streaming, "")
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				assistantMarkdown(source, 80, colors, streaming, "")
			}
		})
	}
}
