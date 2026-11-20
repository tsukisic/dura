package sdk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	UIAutocompleteAction = "autocomplete"
	UIAutocompleteType   = "extension_ui_autocomplete"
	autocompleteTimeout  = 500 * time.Millisecond
)

type UIAutocompleteResult struct {
	Suggestions []UIAutocompleteItem `json:"suggestions"`
	// Scopes identifies the extension generations that could affect this result.
	Scopes    []string `json:"scopes,omitempty"`
	Cancelled bool     `json:"cancelled,omitempty"`
}

type UIAutocomplete struct {
	TriggerCharacters []string              `json:"triggerCharacters,omitempty"`
	Suggestions       *[]UIAutocompleteItem `json:"suggestions,omitempty"`
}

func (a *UIAutocomplete) validate() error {
	seen := make(map[string]bool)
	for _, trigger := range a.TriggerCharacters {
		r, size := utf8.DecodeRuneInString(trigger)
		if size != len(trigger) || !utf8.ValidString(trigger) || !unicode.IsGraphic(r) || autocompleteSeparator(r) || seen[trigger] {
			return fmt.Errorf("invalid or duplicate autocomplete trigger %q", trigger)
		}
		seen[trigger] = true
	}
	return nil
}

// UIAutocompleteInput is an immutable editor snapshot. Offsets are UTF-8 bytes.
type UIAutocompleteInput struct {
	Draft  string `json:"draft"`
	Cursor int    `json:"cursor"`
	Force  bool   `json:"force,omitempty"`
}

func (in UIAutocompleteInput) Validate() error {
	if !utf8.ValidString(in.Draft) || !byteBoundary(in.Draft, in.Cursor) {
		return errors.New("autocomplete cursor must be on a UTF-8 boundary in the draft")
	}
	return nil
}

type UIAutocompleteQuery struct {
	UIAutocompleteInput
	Prefix   string               `json:"prefix"`
	Previous []UIAutocompleteItem `json:"previous"`
}

type UIAutocompleteItem struct {
	Value       string              `json:"value"`
	Label       string              `json:"label,omitempty"`
	Description string              `json:"description,omitempty"`
	Edit        *UIAutocompleteEdit `json:"edit,omitempty"`
	Continue    bool                `json:"continue,omitempty"`
}

// UIAutocompleteEdit replaces Draft[Start:End]. Cursor is a byte offset in
// the resulting draft. Omit it to place the cursor after Text.
type UIAutocompleteEdit struct {
	Start  int    `json:"start"`
	End    int    `json:"end"`
	Text   string `json:"text"`
	Cursor *int   `json:"cursor,omitempty"`
}

func (e UIAutocompleteEdit) Apply(draft string) (string, int, error) {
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

// HasAutocomplete reports whether the provider still belongs to the frontend.
func (c *UICall) HasAutocomplete() bool {
	return c.Request.Config != nil && c.Request.Config.Autocomplete != nil &&
		c.Context.Err() == nil && (c.Lifetime == nil || c.Lifetime.Err() == nil) &&
		(c.AutocompleteContext == nil || c.AutocompleteContext.Err() == nil)
}

// AutocompleteActive reports whether the snapshot triggers a request.
func AutocompleteActive(input UIAutocompleteInput, base []UIAutocompleteItem, providers []*UICall) bool {
	if !byteBoundary(input.Draft, input.Cursor) {
		return false
	}
	if input.Force || len(base) != 0 || input.builtinPrefix() != "" {
		return true
	}
	for _, call := range providers {
		if call.HasAutocomplete() && input.prefix(call.Request.Config.Autocomplete.TriggerCharacters) != "" {
			return true
		}
	}
	return false
}

// CompleteAutocomplete layers providers in load order over the local baseline.
// Failed callbacks preserve the results produced so far.
func CompleteAutocomplete(parent context.Context, input UIAutocompleteInput, base []UIAutocompleteItem, providers []*UICall) ([]UIAutocompleteItem, error) {
	if err := input.Validate(); err != nil {
		return nil, err
	}
	items := base
	if items == nil {
		items = []UIAutocompleteItem{}
	}
	if !AutocompleteActive(input, base, providers) {
		return items, parent.Err()
	}
	// Bound the entire stack, including extensions loaded ahead of this one.
	ctx, cancel := context.WithTimeout(parent, autocompleteTimeout)
	defer cancel()
	for _, call := range providers {
		if ctx.Err() != nil {
			break
		}
		if !call.HasAutocomplete() {
			return base, context.Canceled
		}
		config := call.Request.Config.Autocomplete
		prefix := input.prefix(config.TriggerCharacters)
		if config.Suggestions != nil {
			for _, item := range *config.Suggestions {
				if prefix != "" && strings.HasPrefix(item.Value, prefix) {
					item = normalizeAutocompleteItem(input, prefix, item)
					if _, _, err := item.Edit.Apply(input.Draft); err == nil && item.Label != "" {
						items = append(items, item)
					}
				}
			}
			continue
		}
		if prefix == "" {
			prefix = input.builtinPrefix()
		}
		query := UIAutocompleteQuery{UIAutocompleteInput: input, Prefix: prefix, Previous: items}
		result, err := call.Invoke(ctx, UIAction{Kind: UIAutocompleteAction, Autocomplete: &query})
		if err != nil || result.Suggestions == nil {
			continue
		}
		next := make([]UIAutocompleteItem, 0, len(*result.Suggestions))
		for _, item := range *result.Suggestions {
			item = normalizeAutocompleteItem(input, prefix, item)
			if _, _, err := item.Edit.Apply(input.Draft); err == nil && item.Label != "" {
				next = append(next, item)
			}
		}
		if len(next) != 0 || len(*result.Suggestions) == 0 {
			items = next
		}
	}
	for _, call := range providers {
		if !call.HasAutocomplete() {
			return base, context.Canceled
		}
	}
	// A callback deadline keeps the previous layer. A canceled snapshot is stale.
	if err := parent.Err(); err != nil {
		return base, err
	}
	return items, nil
}

func normalizeAutocompleteItem(input UIAutocompleteInput, prefix string, item UIAutocompleteItem) UIAutocompleteItem {
	if item.Label == "" {
		item.Label = item.Value
	}
	if item.Edit == nil {
		item.Edit = &UIAutocompleteEdit{Start: input.Cursor - len(prefix), End: input.Cursor, Text: item.Value}
	}
	return item
}

func (in UIAutocompleteInput) builtinPrefix() string {
	before := in.Draft[:in.Cursor]
	if strings.HasPrefix(before, "/") && !strings.ContainsFunc(before, unicode.IsSpace) {
		return before
	}
	return in.prefix([]string{"@"})
}

func (in UIAutocompleteInput) prefix(triggers []string) string {
	before := in.Draft[:in.Cursor]
	start := 0
	for offset, r := range before {
		if autocompleteSeparator(r) {
			start = offset + utf8.RuneLen(r)
		}
	}
	token := before[start:]
	for {
		for _, trigger := range triggers {
			if strings.HasPrefix(token, trigger) {
				return token
			}
		}
		if token == "" || !strings.ContainsRune("([{<`", rune(token[0])) {
			return ""
		}
		token = token[1:]
	}
}

func autocompleteSeparator(r rune) bool {
	return unicode.IsSpace(r) || strings.ContainsRune("、。〃々〈〉《》「」『』【】〔〕〖〗〘〙〚〛〜〝〞〟〰，．：；！？（）［］｛｝“”‘’…—", r)
}
