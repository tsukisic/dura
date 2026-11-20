package tui

import (
	"strconv"
	"strings"

	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/alecthomas/chroma/v2"
	"github.com/alecthomas/chroma/v2/lexers"
	"github.com/charmbracelet/x/ansi"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	gfm "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

var markdownParser = goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser()

type markdownRenderer struct {
	source []byte
	colors palette
	cwd    string
}

func renderMarkdown(input string, width int, colors palette, cwd string) []string {
	renderer := markdownRenderer{source: []byte(safeText(input)), colors: colors, cwd: cwd}
	doc := markdownParser.Parse(text.NewReader(renderer.source))
	return renderer.blocks(doc, max(1, width), true)
}

func (r *markdownRenderer) blocks(parent ast.Node, width int, spaced bool) []string {
	var lines []string
	for node := parent.FirstChild(); node != nil; node = node.NextSibling() {
		block := r.block(node, width)
		if len(block) == 0 {
			continue
		}
		if spaced && len(lines) > 0 {
			lines = append(lines, "")
		}
		lines = append(lines, block...)
	}
	return lines
}

func (r *markdownRenderer) block(node ast.Node, width int) []string {
	switch node := node.(type) {
	case *ast.Heading:
		return r.inlines(node, &r.colors.heading).wrap(width, true)
	case *ast.Paragraph, *ast.TextBlock:
		return r.inlines(node, &r.colors.text).wrap(width, true)
	case *ast.Blockquote:
		prefix, indent := "│ ", 2
		if width <= 2 {
			prefix, indent = "", 0
		}
		lines := r.blocks(node, width-indent, true)
		for i := range lines {
			lines[i] = r.colors.muted.Render(prefix) + lines[i]
		}
		return lines
	case *ast.List:
		return r.list(node, width)
	case *ast.FencedCodeBlock:
		return r.code(r.sourceLines(node.Lines()), string(node.Language(r.source)), width)
	case *ast.CodeBlock:
		return r.code(r.sourceLines(node.Lines()), "", width)
	case *gfm.Table:
		return r.table(node, width)
	case *ast.ThematicBreak:
		return []string{r.colors.muted.Render(strings.Repeat("─", min(width, 12)))}
	case *ast.HTMLBlock:
		var raw markdownText
		raw.write(r.sourceLines(node.Lines()), &r.colors.text)
		if node.HasClosure() {
			raw.write(string(node.ClosureLine.Value(r.source)), &r.colors.text)
		}
		return raw.wrap(width, true)
	}
	return r.blocks(node, width, true)
}

func (r *markdownRenderer) list(list *ast.List, width int) []string {
	var lines []string
	number := list.Start
	for item := list.FirstChild(); item != nil; item = item.NextSibling() {
		mark := "•"
		if list.IsOrdered() {
			mark = strconv.Itoa(number) + string(list.Marker)
			number++
		}
		if len(lines) > 0 && !list.IsTight {
			lines = append(lines, "")
		}
		indent := ansi.StringWidth(mark) + 1
		if width <= indent {
			lines = append(lines, clipLine(r.colors.muted.Render(mark), width))
			lines = append(lines, r.blocks(item, width, !list.IsTight)...)
			continue
		}
		itemLines := r.blocks(item, width-indent, !list.IsTight)
		if len(itemLines) == 0 {
			lines = append(lines, r.colors.muted.Render(mark))
			continue
		}
		lines = append(lines, r.colors.muted.Render(mark)+" "+itemLines[0])
		for _, line := range itemLines[1:] {
			lines = append(lines, strings.Repeat(" ", indent)+line)
		}
	}
	return lines
}

func (r *markdownRenderer) sourceLines(lines *text.Segments) string {
	var src strings.Builder
	for i := 0; i < lines.Len(); i++ {
		segment := lines.At(i)
		src.Write(segment.Value(r.source))
	}
	return src.String()
}

func (r *markdownRenderer) inlines(parent ast.Node, style *lipgloss.Style) *markdownText {
	var out markdownText
	r.inlineChildren(&out, parent, style)
	return &out
}

func (r *markdownRenderer) inlineChildren(out *markdownText, parent ast.Node, style *lipgloss.Style) {
	for node := parent.FirstChild(); node != nil; node = node.NextSibling() {
		switch node := node.(type) {
		case *ast.Text:
			value := node.Value(r.source)
			if !node.IsRaw() {
				value = util.ResolveEntityNames(util.ResolveNumericReferences(util.UnescapePunctuations(value)))
			}
			// Entity decoding can introduce controls into otherwise safe source.
			out.write(safeText(string(value)), style)
			if node.HardLineBreak() {
				out.write("\n", style)
			} else if node.SoftLineBreak() {
				out.write(" ", style)
			}
		case *ast.String:
			out.write(safeText(string(node.Value)), style)
		case *ast.Emphasis:
			if node.Level == 2 {
				r.inlineChildren(out, node, new(style.Bold(true)))
			} else {
				r.inlineChildren(out, node, new(style.Italic(true)))
			}
		case *gfm.Strikethrough:
			r.inlineChildren(out, node, new(style.Strikethrough(true)))
		case *gfm.TaskCheckBox:
			mark := "[ ] "
			if node.IsChecked {
				mark = "[x] "
			}
			out.write(mark, &r.colors.muted)
		case *ast.CodeSpan:
			codeStyle := markdownForeground(*style, r.colors.heading, "6")
			for child := node.FirstChild(); child != nil; child = child.NextSibling() {
				value := string(child.(*ast.Text).Value(r.source))
				out.write(strings.ReplaceAll(value, "\n", " "), &codeStyle)
			}
		case *ast.Link:
			start := len(out.spans)
			r.inlineChildren(out, node, style)
			destination := markdownLinkDestination(node.Destination)
			link := resolveMarkdownLink(destination, r.cwd)
			if start == len(out.spans) {
				out.write(safeText(destination), style)
			}
			out.linkFrom(start, markdownLinkURI(link), r.colors.link)
		case *ast.AutoLink:
			label := string(node.Label(r.source))
			destination := string(node.URL(r.source))
			if node.AutoLinkType == ast.AutoLinkEmail {
				destination = "mailto:" + destination
			}
			link := resolveMarkdownLink(destination, r.cwd)
			start := len(out.spans)
			out.write(markdownAutoLinkLabel(link, label), style)
			out.linkFrom(start, markdownLinkURI(link), r.colors.link)
		case *ast.Image:
			start := out.text.Len()
			r.inlineChildren(out, node, style)
			r.linkAddress(out, node.Destination, start)
		case *ast.RawHTML:
			out.write(r.sourceLines(node.Segments), style)
		default:
			r.inlineChildren(out, node, style)
		}
	}
}

func (r *markdownRenderer) linkAddress(out *markdownText, destination []byte, start int) {
	url := safeText(markdownLinkDestination(destination))
	if url == "" || out.text.String()[start:] == url {
		return
	}
	if out.text.Len() > start {
		url = " (" + url + ")"
	}
	out.write(url, &r.colors.muted)
}

func markdownForeground(style, theme lipgloss.Style, fallback string) lipgloss.Style {
	foreground := theme.GetForeground()
	if _, unset := foreground.(lipgloss.NoColor); unset {
		foreground = lipgloss.Color(fallback)
	}
	return style.Foreground(foreground)
}

func (r *markdownRenderer) code(code, language string, width int) []string {
	code = strings.TrimSuffix(code, "\n")
	var out markdownText
	// Cap highlighting work for unusually large blocks. The full source is
	// still rendered and wrapped one logical line at a time.
	if language == "" || len(code) > 64<<10 {
		out.write(code, &r.colors.text)
		return out.wrap(width, false)
	}
	lexer := lexers.Get(language)
	if lexer == nil {
		out.write(code, &r.colors.text)
		return out.wrap(width, false)
	}
	tokens, err := lexer.Tokenise(nil, code)
	if err != nil {
		out.write(code, &r.colors.text)
		return out.wrap(width, false)
	}
	keyword := markdownForeground(r.colors.text, r.colors.heading, "4").Bold(true)
	comment := r.colors.muted.Italic(true)
	literalString := lipgloss.NewStyle().Foreground(lipgloss.Color("2"))
	literalNumber := lipgloss.NewStyle().Foreground(lipgloss.Color("3"))
	for token := tokens(); token != chroma.EOF; token = tokens() {
		style := &r.colors.text
		switch {
		case token.Type.InCategory(chroma.Keyword), token.Type == chroma.NameFunction:
			style = &keyword
		case token.Type.InCategory(chroma.Comment):
			style = &comment
		case token.Type.InSubCategory(chroma.LiteralString):
			style = &literalString
		case token.Type.InSubCategory(chroma.LiteralNumber):
			style = &literalNumber
		}
		out.write(token.Value, style)
	}
	return out.wrap(width, false)
}

func (r *markdownRenderer) table(node *gfm.Table, width int) []string {
	var rows [][]*markdownText
	columns := make([]int, len(node.Alignments))
	for row := node.FirstChild(); row != nil; row = row.NextSibling() {
		var cells []*markdownText
		style := &r.colors.text
		if row.Kind() == gfm.KindTableHeader {
			style = &r.colors.heading
		}
		for cell := row.FirstChild(); cell != nil; cell = cell.NextSibling() {
			value := r.inlines(cell, style)
			columns[len(cells)] = max(columns[len(cells)], ansi.StringWidth(value.text.String()))
			cells = append(cells, value)
		}
		rows = append(rows, cells)
	}
	// Each column adds two spaces and one border. Keep every cell visible
	// when the terminal is too narrow for the full grid.
	tableWidth := 1
	for _, columnWidth := range columns {
		tableWidth += columnWidth + 3
	}
	if tableWidth > width {
		return r.narrowTable(rows, width)
	}

	grid := table.New().Border(lipgloss.NormalBorder()).BorderStyle(r.colors.muted).
		StyleFunc(func(_ int, column int) lipgloss.Style {
			style := lipgloss.NewStyle().Padding(0, 1)
			switch node.Alignments[column] {
			case gfm.AlignRight:
				return style.Align(lipgloss.Right)
			case gfm.AlignCenter:
				return style.Align(lipgloss.Center)
			default:
				return style
			}
		})
	for i, row := range rows {
		cells := make([]string, len(row))
		for j, cell := range row {
			cells[j] = strings.Join(cell.wrap(width, true), "\n")
		}
		if i == 0 {
			grid.Headers(cells...)
		} else {
			grid.Row(cells...)
		}
	}
	return strings.Split(grid.String(), "\n")
}

func (r *markdownRenderer) narrowTable(rows [][]*markdownText, width int) []string {
	var lines []string
	if len(rows) == 1 {
		for _, cell := range rows[0] {
			lines = append(lines, cell.wrap(width, true)...)
		}
		return lines
	}
	for _, row := range rows[1:] {
		if len(lines) > 0 {
			lines = append(lines, "")
		}
		for column, cell := range row {
			var field markdownText
			header := rows[0][column]
			if header.text.Len() > 0 {
				field.append(header)
				field.write(": ", &r.colors.heading)
			}
			field.append(cell)
			lines = append(lines, field.wrap(width, true)...)
		}
	}
	return lines
}

type markdownSpan struct {
	end   int
	style *lipgloss.Style
	link  string
}

type markdownText struct {
	text  strings.Builder
	spans []markdownSpan
}

func (m *markdownText) write(s string, style *lipgloss.Style) {
	if s == "" {
		return
	}
	m.text.WriteString(s)
	m.spans = append(m.spans, markdownSpan{end: m.text.Len(), style: style})
}

func (m *markdownText) append(other *markdownText) {
	offset := m.text.Len()
	m.text.WriteString(other.text.String())
	for _, span := range other.spans {
		span.end += offset
		m.spans = append(m.spans, span)
	}
}

func (m *markdownText) linkFrom(start int, link string, appearance lipgloss.Style) {
	if link == "" {
		return
	}
	for i := start; i < len(m.spans); i++ {
		m.spans[i].link = link
		m.spans[i].style = new(m.spans[i].style.Foreground(appearance.GetForeground()))
	}
}

func (m *markdownText) wrap(width int, words bool) []string {
	input := m.text.String()
	var lines []string
	var offset, span int
	for line := range strings.SplitSeq(input, "\n") {
		for _, part := range wrapLine(line, width, words) {
			var out strings.Builder
			start, end := offset+part.start, offset+part.end
			tooWide := ansi.StringWidth(input[start:end]) > width
			var link string
			for start < end {
				for m.spans[span].end <= start {
					span++
				}
				run := m.spans[span]
				if run.link != link {
					if link != "" {
						out.WriteString(ansi.ResetHyperlink())
					}
					link = run.link
					if link != "" {
						out.WriteString(ansi.SetHyperlink(link))
					}
				}
				stop := min(end, run.end)
				value := input[start:stop]
				if tooWide {
					value, stop = "…", end
				}
				out.WriteString(run.style.Render(value))
				start = stop
			}
			if link != "" {
				out.WriteString(ansi.ResetHyperlink())
			}
			lines = append(lines, out.String())
		}
		offset += len(line) + 1
	}
	return lines
}
