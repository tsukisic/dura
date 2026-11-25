package autocomplete

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Input is an immutable editor snapshot. Offsets are UTF-8 bytes.
type Input struct {
	Draft  string
	Cursor int
	Force  bool
}

func (in Input) Validate() error {
	if !utf8.ValidString(in.Draft) || !byteBoundary(in.Draft, in.Cursor) {
		return errors.New("autocomplete cursor must be on a UTF-8 boundary in the draft")
	}
	return nil
}

type Item struct {
	Value       string
	Label       string
	Description string
	Edit        *Edit
	Continue    bool
}

// Edit replaces Draft[Start:End]. Cursor is a byte offset in
// the resulting draft. Omit it to place the cursor after Text.
type Edit struct {
	Start  int
	End    int
	Text   string
	Cursor *int
}

func (e Edit) Apply(draft string) (string, int, error) {
	if e.Start > e.End || !byteBoundary(draft, e.Start) || !byteBoundary(draft, e.End) || !utf8.ValidString(e.Text) ||
		strings.ContainsFunc(e.Text, func(r rune) bool { return unicode.IsControl(r) && r != '\n' }) {
		return "", 0, errors.New("invalid autocomplete edit range or text")
	}
	text := draft[:e.Start] + e.Text + draft[e.End:]
	cursor := e.Start + len(e.Text)
	if e.Cursor != nil {
		cursor = *e.Cursor
	}
	if !byteBoundary(text, cursor) {
		return "", 0, errors.New("invalid autocomplete edit cursor")
	}
	return text, cursor, nil
}

func byteBoundary(text string, at int) bool {
	return at >= 0 && at <= len(text) && (at == len(text) || utf8.RuneStart(text[at]))
}
