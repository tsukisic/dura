package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"golang.org/x/text/unicode/norm"
)

type editInput struct {
	OldText *string `json:"oldText"`
	NewText *string `json:"newText"`
}

type replacement struct {
	start, end int
	index      int
	text       string
}

type editArgs struct {
	path    string
	edits   []editInput
	content *string
}

func decodeEditArgs(raw json.RawMessage) (editArgs, error) {
	var args struct {
		Path    *string
		Edits   json.RawMessage
		Content json.RawMessage
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return editArgs{}, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return editArgs{}, err
	}
	if strings.TrimSpace(path) == "" {
		return editArgs{}, errors.New("edit path must not be empty")
	}
	if (args.Edits == nil) == (args.Content == nil) {
		return editArgs{}, errors.New("edit requires exactly one of edits or content")
	}
	if args.Content != nil {
		var content *string
		if err := json.Unmarshal(args.Content, &content); err != nil {
			return editArgs{}, err
		}
		if content == nil {
			return editArgs{}, errors.New("content must be a string")
		}
		return editArgs{path: path, content: content}, nil
	}
	edits, err := parseEdits(args.Edits)
	return editArgs{path: path, edits: edits}, err
}

func editTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	args, err := decodeEditArgs(raw)
	if err != nil {
		return nil, err
	}
	target, err := CanonicalMutationKey(resolvePath(cwd, args.path))
	if err != nil {
		return nil, err
	}
	var blocks []agent.Block
	err = mutateFileWithKey(ctx, target, func() (retErr error) {
		volume := filepath.VolumeName(target) + string(filepath.Separator)
		rel, err := filepath.Rel(volume, target)
		if err != nil {
			return err
		}
		root, err := os.OpenRoot(volume)
		if err != nil {
			return err
		}
		parent, base, err := openParentRootNoFollow(ctx, root, rel, args.content != nil)
		if err != nil {
			return err
		}
		defer func() { retErr = errors.Join(retErr, parent.Close()) }()

		if args.content != nil {
			blocks, err = overwriteInParent(ctx, parent, base, args.path, *args.content)
			return err
		}
		apply, result := editTransform(args.path, args.edits)
		if err := editFileInParentRoot(ctx, parent, base, args.path, apply); err != nil {
			return fmt.Errorf("could not edit file: %s: %w", args.path, err)
		}
		blocks = result()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return blocks, nil
}

func editTransform(path string, edits []editInput) (func([]byte) ([]byte, error), func() []agent.Block) {
	var outcome editOutcome
	return func(rawContent []byte) ([]byte, error) {
			var err error
			outcome, err = applyFileEdits(rawContent, path, edits)
			if err != nil {
				return nil, err
			}
			return []byte(outcome.Final), nil
		}, func() []agent.Block {
			return editSuccessResult(path, len(edits), outcome)
		}
}

// editOutcome is the result of applying text replacements to one file.
type editOutcome struct {
	// Final is the content to persist, including the original BOM when present.
	Final string
	Diff  string
	// StartLine is the 1-based first changed line of the pre-edit text, or 0.
	StartLine int
	// Before and After are the pre/post text without the BOM.
	Before string
	After  string
}

func applyFileEdits(rawContent []byte, path string, edits []editInput) (editOutcome, error) {
	if !utf8.Valid(rawContent) {
		return editOutcome{}, fmt.Errorf("could not edit file: %s: invalid UTF-8", path)
	}
	original := string(rawContent)
	const bom = "\ufeff"
	content := strings.TrimPrefix(original, bom)
	changes, err := matchEdits(normalizeLineEndings(content), path, edits)
	if err != nil {
		return editOutcome{}, err
	}
	final, spans := applyEdits(content, changes)
	outcome := editOutcome{Diff: editDiff(content, final, spans), Before: content, After: final}
	if len(spans) > 0 {
		outcome.StartLine = lineNumberAt(content, spans[0].oldStart)
	}
	if content != original {
		outcome.Final = bom + final
	} else {
		outcome.Final = final
	}
	return outcome, nil
}

// lineNumberAt reports the 1-based line holding byte offset in text.
func lineNumberAt(text string, offset int) int {
	if offset < 0 {
		return 0
	}
	if offset > len(text) {
		offset = len(text)
	}
	return strings.Count(text[:offset], "\n") + 1
}

func editSuccessResult(path string, count int, outcome editOutcome) []agent.Block {
	preview := ToolPreview{Name: "edit", Path: path, Diff: outcome.Diff, StartLine: outcome.StartLine}
	if previewTextFits(outcome.Before, outcome.After) {
		preview.OldText, preview.NewText = &outcome.Before, &outcome.After
	}
	return previewResult(fmt.Sprintf("Successfully replaced %d block(s) in %s.", count, path), preview)
}

func parseEdits(raw json.RawMessage) ([]editInput, error) {
	// Some model adapters encode the array as a JSON string.
	raw = bytes.TrimSpace(raw)
	if len(raw) > 0 && raw[0] == '"' {
		var encoded string
		if err := json.Unmarshal(raw, &encoded); err != nil {
			return nil, err
		}
		raw = []byte(encoded)
	}
	var edits []editInput
	if err := json.Unmarshal(raw, &edits); err != nil {
		return nil, err
	}
	if len(edits) == 0 {
		return nil, errors.New("edit tool input is invalid: edits must contain at least one replacement")
	}
	for i, edit := range edits {
		if edit.OldText == nil || edit.NewText == nil {
			return nil, fmt.Errorf("edits[%d] must provide oldText and newText strings", i)
		}
	}
	return edits, nil
}

func normalizeLineEndings(text string) string {
	return strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
}

func fuzzyText(text string) string {
	text = norm.NFKC.String(text)
	text = strings.Map(func(r rune) rune {
		switch {
		case r >= '\u2018' && r <= '\u201b':
			return '\''
		case r >= '\u201c' && r <= '\u201f':
			return '"'
		case r >= '\u2010' && r <= '\u2015', r == '\u2212':
			return '-'
		case unicode.Is(unicode.Zs, r):
			return ' '
		default:
			return r
		}
	}, text)
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimRightFunc(line, func(r rune) bool { return unicode.IsSpace(r) || r == '\ufeff' })
	}
	return strings.Join(lines, "\n")
}

func matchEdits(content, path string, edits []editInput) ([]replacement, error) {
	oldTexts := make([]string, len(edits))
	useFuzzy := false
	for i, edit := range edits {
		oldTexts[i] = normalizeLineEndings(*edit.OldText)
		if oldTexts[i] == "" {
			return nil, fmt.Errorf("edits[%d].oldText must not be empty in %s", i, path)
		}
		if !strings.Contains(content, oldTexts[i]) {
			useFuzzy = true
		}
	}

	foldedContent := fuzzyText(content)
	base := content
	if useFuzzy {
		base = foldedContent
	}
	changes := make([]replacement, 0, len(edits))
	for i, oldText := range oldTexts {
		foldedOld := fuzzyText(oldText)
		target := oldText
		if useFuzzy {
			target = foldedOld
		}
		start := strings.Index(base, target)
		if target == "" || start < 0 {
			if len(edits) == 1 {
				return nil, fmt.Errorf("could not find the exact text in %s. The old text must match exactly including all whitespace and newlines", path)
			}
			return nil, fmt.Errorf("could not find edits[%d] in %s. The oldText must match exactly including all whitespace and newlines", i, path)
		}
		occurrences := strings.Count(base, target)
		if foldedOld != "" {
			occurrences = max(occurrences, strings.Count(foldedContent, foldedOld))
		}
		if occurrences > 1 {
			return nil, fmt.Errorf("found %d occurrences of edits[%d] in %s. Each oldText must be unique. Please provide more context to make it unique", occurrences, i, path)
		}
		changes = append(changes, replacement{start, start + len(target), i, normalizeLineEndings(*edits[i].NewText)})
	}

	slices.SortFunc(changes, func(a, b replacement) int { return a.start - b.start })
	for i := 1; i < len(changes); i++ {
		previous, current := changes[i-1], changes[i]
		if previous.end > current.start {
			return nil, fmt.Errorf("edits[%d] and edits[%d] overlap in %s. Merge them into one edit or target disjoint regions", previous.index, current.index, path)
		}
	}
	if useFuzzy {
		changes = widenToLines(content, base, changes)
	}
	for _, change := range changes {
		if content[change.start:change.end] != change.text {
			return changes, nil
		}
	}
	return nil, fmt.Errorf("no changes made to %s. The replacement produced identical content", path)
}

// A fuzzy edit can change byte widths while matching. Map its touched lines
// back to the original and preserve the bytes on every other line.
func widenToLines(original, folded string, changes []replacement) []replacement {
	originalStarts, foldedStarts := lineBorders(original), lineBorders(folded)
	var widened []replacement
	for i := 0; i < len(changes); {
		first := changes[i]
		startLine := sort.SearchInts(foldedStarts, first.start+1) - 1
		endLine := sort.SearchInts(foldedStarts, first.end)
		next := i + 1
		for next < len(changes) && changes[next].start < foldedStarts[endLine] {
			endLine = sort.SearchInts(foldedStarts, changes[next].end)
			next++
		}

		var text strings.Builder
		position := foldedStarts[startLine]
		for _, change := range changes[i:next] {
			text.WriteString(folded[position:change.start])
			text.WriteString(change.text)
			position = change.end
		}
		text.WriteString(folded[position:foldedStarts[endLine]])
		widened = append(widened, replacement{start: originalStarts[startLine], end: originalStarts[endLine], text: text.String()})
		i = next
	}
	return widened
}

func lineBorders(text string) []int {
	// Keep one offset per logical line, including a final empty line, plus
	// the terminal boundary used to map replacements that end at EOF.
	borders := []int{0}
	for i := 0; i < len(text); i++ {
		if text[i] == '\n' {
			borders = append(borders, i+1)
		}
	}
	return append(borders, len(text))
}

func applyEdits(content string, changes []replacement) (string, []editSpan) {
	var final strings.Builder
	spans := make([]editSpan, 0, len(changes))
	position := 0
	// Each CRLF contributes one extra original byte. Track the positions
	// of those bytes as the sorted replacement offsets advance.
	extra := 0
	nextCRLF := strings.Index(content, "\r\n")
	originalOffset := func(normalizedOffset int) int {
		for nextCRLF >= 0 && nextCRLF-extra < normalizedOffset {
			extra++
			searchFrom := nextCRLF + 2
			nextCRLF = strings.Index(content[searchFrom:], "\r\n")
			if nextCRLF >= 0 {
				nextCRLF += searchFrom
			}
		}
		return normalizedOffset + extra
	}
	endsWithCR := false
	appendPart := func(part string) {
		if part == "" {
			return
		}
		// Keep two line breaks when a lone CR meets a separate LF at a seam.
		if endsWithCR && part[0] == '\n' {
			final.WriteByte('\n')
		}
		final.WriteString(part)
		endsWithCR = part[len(part)-1] == '\r'
	}
	for _, change := range changes {
		start := originalOffset(change.start)
		appendPart(content[position:start])
		ending := lineEndingAt(content, start)
		newStart := final.Len()
		appendPart(strings.ReplaceAll(change.text, "\n", ending))
		position = originalOffset(change.end)
		spans = append(spans, editSpan{start, position, newStart, final.Len()})
	}
	appendPart(content[position:])
	return final.String(), spans
}

func lineEndingAt(text string, start int) string {
	next := strings.IndexByte(text[start:], '\n')
	if next >= 0 {
		next += start
	} else {
		next = strings.LastIndexByte(text[:start], '\n')
	}
	if next > 0 && text[next-1] == '\r' {
		return "\r\n"
	}
	if next < 0 && strings.ContainsRune(text, '\r') {
		return "\r"
	}
	return "\n"
}
