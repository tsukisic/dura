package tui

import (
	"image"
	"os/exec"
	"runtime"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	uv "github.com/charmbracelet/ultraviolet"
	"github.com/charmbracelet/x/ansi"
)

const doubleClickInterval = 500 * time.Millisecond

type mouseSelection struct {
	frame                []string
	width                ansi.Method
	anchor, end          image.Point
	pressed, moved, word bool
	lastClick            image.Point
	lastLine             string
	lastClickAt          time.Time
}

func (s *mouseSelection) reset() {
	*s = mouseSelection{width: s.width}
}

func (s *mouseSelection) active() bool {
	return s.frame != nil && (s.moved || s.word)
}

func (m *model) setSelectionWidth(msg tea.ModeReportMsg) {
	if msg.Mode == ansi.ModeUnicodeCore &&
		(msg.Value == ansi.ModeReset || msg.Value == ansi.ModeSet || msg.Value == ansi.ModePermanentlySet) {
		m.selection.reset()
		m.selection.width = ansi.GraphemeWidth
	}
}

func (m *model) handleMouse(msg tea.MouseMsg) tea.Cmd {
	if m.regularScreen {
		return nil
	}
	event := msg.Mouse()
	selection := &m.selection
	switch msg.(type) {
	case tea.MouseWheelMsg:
		selection.reset()
		if m.extensionUI.current() != nil {
			return nil
		}
		lines := 3
		if event.Mod&tea.ModAlt != 0 {
			lines *= 5
		}
		switch event.Button {
		case tea.MouseWheelUp:
			lines = -lines
		case tea.MouseWheelDown:
		default:
			return nil
		}
		if m.panel != nil {
			m.panel.move(lines)
		} else {
			m.scroll(lines)
		}
	case tea.MouseClickMsg:
		if event.Button == tea.MouseLeft {
			selection.press(m.view().Content, image.Pt(event.X, event.Y), time.Now())
		}
	case tea.MouseMotionMsg:
		if selection.pressed && event.Button == tea.MouseLeft {
			selection.move(image.Pt(event.X, event.Y))
		}
	case tea.MouseReleaseMsg:
		if selection.pressed && (event.Button == tea.MouseLeft || event.Button == tea.MouseNone) {
			return m.releaseMouse(image.Pt(event.X, event.Y))
		}
	}
	return nil
}

func (s *mouseSelection) press(content string, point image.Point, now time.Time) {
	lastClick, lastLine, lastClickAt := s.lastClick, s.lastLine, s.lastClickAt
	s.reset()
	s.frame = strings.Split(content, "\n")
	if point.Y < 0 || point.Y >= len(s.frame) {
		s.reset()
		return
	}
	s.anchor, s.end, s.pressed = point, point, true
	if point.Y != lastClick.Y || now.Sub(lastClickAt) > doubleClickInterval || s.frame[point.Y] != lastLine {
		return
	}
	line := s.line(point.Y)
	start, end, ok := wordAt(line, point.X)
	if ok && lastClick.X >= start && lastClick.X <= end {
		s.word = true
		s.anchor.X, s.end.X = start, end
		s.lastClick = point
	}
}

func (s *mouseSelection) move(point image.Point) {
	point.X = max(0, point.X)
	point.Y = max(0, min(point.Y, len(s.frame)-1))
	if s.word {
		if point == s.lastClick {
			return
		}
		s.anchor = s.lastClick
		s.word = false
	}
	s.moved = s.moved || point != s.anchor
	s.end = point
}

func (m *model) releaseMouse(point image.Point) tea.Cmd {
	selection := &m.selection
	selection.move(point)
	selection.pressed = false
	if selection.active() {
		if text := m.selectedText(); strings.TrimSpace(text) != "" {
			return m.copy(text)
		}
		return nil
	}

	current := m.view().Content
	if !selection.matches(current, point.Y, point.Y) {
		selection.reset()
		return nil
	}
	link := linkAt(selection.line(point.Y), point.X)
	selection.lastClick, selection.lastLine, selection.lastClickAt = point, selection.frame[point.Y], time.Now()
	selection.frame = nil
	if link != "" {
		return m.openMouseLink(link)
	}
	if m.panel != nil && m.extensionUI.current() == nil {
		revision := m.extensionUI.historyRevision
		cmd := m.selectPanelItem(point.Y)
		if revision != m.extensionUI.historyRevision {
			cmd = tea.Batch(cmd, m.scheduleExtensionRenders())
		}
		return cmd
	}
	return nil
}

func (s *mouseSelection) line(row int) uv.Line {
	lines := uv.NewStyledString(s.frame[row]).Lines(s.width)
	if len(lines) == 0 {
		return nil
	}
	return lines[0]
}

func (s *mouseSelection) bounds() (first, last image.Point) {
	first, last = s.anchor, s.end
	if first.Y > last.Y || (first.Y == last.Y && first.X > last.X) {
		first, last = last, first
	}
	return first, last
}

func (s *mouseSelection) matches(content string, firstRow, lastRow int) bool {
	rows := strings.Split(content, "\n")
	if firstRow < 0 || lastRow >= len(rows) || lastRow >= len(s.frame) {
		return false
	}
	for row := firstRow; row <= lastRow; row++ {
		if rows[row] != s.frame[row] {
			return false
		}
	}
	return true
}

func selectedCells(line uv.Line, row int, first, last image.Point) (start, end int) {
	column := 0
	start = len(line)
	for i, cell := range line {
		right := column + cell.Width - 1
		if (row != first.Y || right >= first.X) && (row != last.Y || column <= last.X) {
			start = min(start, i)
			end = i + 1
		}
		column += cell.Width
	}
	return start, max(start, end)
}

func (m *model) selectedText() string {
	selection := &m.selection
	if !selection.active() {
		return ""
	}
	first, last := selection.bounds()
	if !selection.matches(m.view().Content, first.Y, last.Y) {
		return ""
	}
	var text strings.Builder
	for row := first.Y; row <= last.Y; row++ {
		if row > first.Y {
			text.WriteByte('\n')
		}
		line := selection.line(row)
		from, to := selectedCells(line, row, first, last)
		// Cell content can carry terminal image escapes. Copy only visible text.
		text.WriteString(strings.TrimRight(ansi.Strip(line[from:to].String()), " "))
	}
	return text.String()
}

func (s *mouseSelection) highlight(content string) string {
	first, last := s.bounds()
	if !s.matches(content, first.Y, last.Y) {
		return content
	}
	rows := strings.Split(content, "\n")
	for row := first.Y; row <= last.Y; row++ {
		line := s.line(row)
		from, to := selectedCells(line, row, first, last)
		for i := from; i < to; i++ {
			line[i].Style.Attrs ^= uv.AttrReverse
		}
		rows[row] = line.Render()
	}
	return strings.Join(rows, "\n")
}

func wordAt(line uv.Line, x int) (start, end int, ok bool) {
	column := 0
	for i, cell := range line {
		right := column + cell.Width
		if x >= column && x < right {
			if !wordCell(cell) {
				return 0, 0, false
			}
			for left := i - 1; left >= 0 && wordCell(line[left]); left-- {
				column -= line[left].Width
			}
			for next := i + 1; next < len(line) && wordCell(line[next]); next++ {
				right += line[next].Width
			}
			return column, right - 1, true
		}
		column = right
	}
	return 0, 0, false
}

func wordCell(cell uv.Cell) bool {
	r, _ := utf8.DecodeRuneInString(ansi.Strip(cell.Content))
	return unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.IsSymbol(r) || strings.ContainsRune("/-+\\~_.", r)
}

func linkAt(line uv.Line, x int) string {
	for _, cell := range line {
		if x < cell.Width {
			return cell.Link.URL
		}
		x -= cell.Width
	}
	return ""
}

func (m *model) openMouseLink(target string) tea.Cmd {
	link := resolveMarkdownLink(target, "")
	if link == nil {
		return nil
	}
	var command *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		command = exec.CommandContext(m.ctx, "/usr/bin/open", link.String())
	case "windows":
		command = exec.CommandContext(m.ctx, "rundll32.exe", "url.dll,FileProtocolHandler", link.String())
	default:
		command = exec.CommandContext(m.ctx, "xdg-open", link.String())
	}
	return func() tea.Msg {
		return mouseLinkOpened{err: command.Run()}
	}
}

type mouseLinkOpened struct{ err error }
