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
	vpLines              []string
	inViewport           bool
	width                ansi.Method
	anchor, end          image.Point
	lastScreen           image.Point
	pressed, moved, word bool
	lastClick            image.Point
	lastLine             string
	lastClickAt          time.Time
}

func (s *mouseSelection) reset() {
	*s = mouseSelection{width: s.width}
}

func (s *mouseSelection) active() bool {
	return (s.frame != nil || s.vpLines != nil) && (s.moved || s.word)
}

func (m *model) setSelectionWidth(msg tea.ModeReportMsg) {
	if msg.Mode == ansi.ModeUnicodeCore &&
		(msg.Value == ansi.ModeReset || msg.Value == ansi.ModeSet || msg.Value == ansi.ModePermanentlySet) {
		m.selection.reset()
		m.selection.width = ansi.GraphemeWidth
	}
}

func (m *model) canSelectViewport(y int) bool {
	return !m.regularScreen &&
		m.currentDialog() == nil &&
		m.panel == nil &&
		!m.completion.available() &&
		y >= 0 && y < m.viewport.Height() &&
		m.viewport.TotalLineCount() > 0
}

func (m *model) handleMouse(msg tea.MouseMsg) tea.Cmd {
	if m.regularScreen {
		return nil
	}
	event := msg.Mouse()
	selection := &m.selection
	switch msg.(type) {
	case tea.MouseWheelMsg:
		if !selection.pressed {
			selection.reset()
		}
		if m.currentDialog() != nil {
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
			if selection.pressed && selection.inViewport && len(selection.vpLines) > 0 {
				screen := image.Pt(max(0, event.X), max(0, min(event.Y, max(0, m.viewport.Height()-1))))
				if event.X == 0 && event.Y == 0 && (selection.lastScreen.X != 0 || selection.lastScreen.Y != 0) {
					screen = selection.lastScreen
				} else {
					selection.lastScreen = screen
				}
				contentY := max(0, min(m.viewport.YOffset()+screen.Y, len(selection.vpLines)-1))
				selection.move(image.Pt(screen.X, contentY))
			}
		}
	case tea.MouseClickMsg:
		if event.Button == tea.MouseLeft {
			screen := image.Pt(event.X, event.Y)
			if m.canSelectViewport(event.Y) {
				vpLines := strings.Split(m.viewport.GetContent(), "\n")
				contentY := m.viewport.YOffset() + event.Y
				if contentY >= 0 && contentY < len(vpLines) {
					selection.pressViewport(vpLines, image.Pt(event.X, contentY), screen, time.Now())
					return nil
				}
			}
			selection.press(m.view().Content, screen, time.Now())
		}
	case tea.MouseMotionMsg:
		if selection.pressed && event.Button == tea.MouseLeft {
			if selection.inViewport && len(selection.vpLines) > 0 {
				screenY := max(0, min(event.Y, max(0, m.viewport.Height()-1)))
				selection.lastScreen = image.Pt(max(0, event.X), screenY)
				contentY := max(0, min(m.viewport.YOffset()+screenY, len(selection.vpLines)-1))
				selection.move(image.Pt(max(0, event.X), contentY))
			} else {
				selection.move(image.Pt(event.X, event.Y))
			}
		}
	case tea.MouseReleaseMsg:
		if selection.pressed && (event.Button == tea.MouseLeft || event.Button == tea.MouseNone) {
			return m.releaseMouse(image.Pt(event.X, event.Y))
		}
	}
	return nil
}

func (s *mouseSelection) pressViewport(vpLines []string, contentPoint, screenPoint image.Point, now time.Time) {
	lastClick, lastLine, lastClickAt := s.lastClick, s.lastLine, s.lastClickAt
	s.reset()
	if contentPoint.Y < 0 || contentPoint.Y >= len(vpLines) {
		return
	}
	s.inViewport = true
	s.vpLines = vpLines
	s.anchor, s.end, s.lastScreen, s.pressed = contentPoint, contentPoint, screenPoint, true
	if contentPoint.Y != lastClick.Y || now.Sub(lastClickAt) > doubleClickInterval || vpLines[contentPoint.Y] != lastLine {
		return
	}
	line := s.line(contentPoint.Y)
	start, end, ok := wordAt(line, contentPoint.X)
	if ok && lastClick.X >= start && lastClick.X <= end {
		s.word = true
		s.anchor.X, s.end.X = start, end
		s.lastClick = contentPoint
	}
}

func (s *mouseSelection) press(content string, point image.Point, now time.Time) {
	lastClick, lastLine, lastClickAt := s.lastClick, s.lastLine, s.lastClickAt
	s.reset()
	s.frame = strings.Split(content, "\n")
	if point.Y < 0 || point.Y >= len(s.frame) {
		s.reset()
		return
	}
	s.anchor, s.end, s.lastScreen, s.pressed = point, point, point, true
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

func (s *mouseSelection) lines() []string {
	if s.inViewport {
		return s.vpLines
	}
	return s.frame
}

func (s *mouseSelection) move(point image.Point) {
	src := s.lines()
	if len(src) == 0 {
		return
	}
	point.X = max(0, point.X)
	point.Y = max(0, min(point.Y, len(src)-1))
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
	target := point
	if selection.inViewport && len(selection.vpLines) > 0 {
		screenY := max(0, min(point.Y, max(0, m.viewport.Height()-1)))
		contentY := max(0, min(m.viewport.YOffset()+screenY, len(selection.vpLines)-1))
		target = image.Pt(max(0, point.X), contentY)
	}
	selection.move(target)
	selection.pressed = false
	if selection.active() {
		if text := m.selectedText(); strings.TrimSpace(text) != "" {
			return m.copy(text)
		}
		return nil
	}

	if selection.inViewport {
		if !selection.matchesViewport(m.viewport.GetContent(), target.Y, target.Y) {
			selection.reset()
			return nil
		}
		link := linkAt(selection.line(target.Y), target.X)
		selection.lastClick, selection.lastLine, selection.lastClickAt = target, selection.vpLines[target.Y], time.Now()
		selection.vpLines = nil
		selection.inViewport = false
		if link != "" {
			return m.openMouseLink(link)
		}
		return nil
	}

	current := m.view().Content
	if !selection.matches(current, target.Y, target.Y) {
		selection.reset()
		return nil
	}
	link := linkAt(selection.line(target.Y), target.X)
	selection.lastClick, selection.lastLine, selection.lastClickAt = target, selection.frame[target.Y], time.Now()
	selection.frame = nil
	if link != "" {
		return m.openMouseLink(link)
	}
	if m.panel != nil && m.currentDialog() == nil {
		return m.selectPanelItem(target.Y)
	}
	return nil
}

func (s *mouseSelection) line(row int) uv.Line {
	src := s.lines()
	if row < 0 || row >= len(src) {
		return nil
	}
	lines := uv.NewStyledString(src[row]).Lines(s.width)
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

func (s *mouseSelection) matchesViewport(vpContent string, firstRow, lastRow int) bool {
	rows := strings.Split(vpContent, "\n")
	if firstRow < 0 || lastRow >= len(rows) || lastRow >= len(s.vpLines) {
		return false
	}
	for row := firstRow; row <= lastRow; row++ {
		if rows[row] != s.vpLines[row] {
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
	if selection.inViewport {
		if !selection.matchesViewport(m.viewport.GetContent(), first.Y, last.Y) {
			return ""
		}
	} else {
		if !selection.matches(m.view().Content, first.Y, last.Y) {
			return ""
		}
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

func (s *mouseSelection) highlightView(content, vpContent string, yOffset, vpHeight int) string {
	if !s.inViewport {
		return s.highlight(content)
	}
	first, last := s.bounds()
	if !s.matchesViewport(vpContent, first.Y, last.Y) {
		return content
	}
	rows := strings.Split(content, "\n")
	visible := min(vpHeight, len(rows))
	for screenY := 0; screenY < visible; screenY++ {
		contentY := yOffset + screenY
		if contentY < first.Y || contentY > last.Y {
			continue
		}
		line := s.line(contentY)
		from, to := selectedCells(line, contentY, first, last)
		for i := from; i < to; i++ {
			line[i].Style.Attrs ^= uv.AttrReverse
		}
		rows[screenY] = line.Render()
	}
	return strings.Join(rows, "\n")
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
