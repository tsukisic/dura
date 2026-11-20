package autocomplete

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/gopi/sdk"
)

// FileReferences visits standalone @path and @"path with spaces" tokens,
// leaving inline text like an email address alone.
func FileReferences(text string, visit func(start, end int, token string) error) error {
	for i := 0; i < len(text); {
		r, n := utf8.DecodeRuneInString(text[i:])
		if unicode.IsSpace(r) {
			i += n
			continue
		}
		start := i
		end := len(text)
		if next := strings.IndexFunc(text[i:], unicode.IsSpace); next >= 0 {
			end = i + next
		}
		if strings.HasPrefix(text[i:], "@\"") {
			if quoted, err := strconv.QuotedPrefix(text[i+1:]); err == nil {
				end = i + 1 + len(quoted)
			} else {
				end = len(text)
			}
		}
		i = end
		if text[start] == '@' {
			if err := visit(start, end, text[start+1:end]); err != nil {
				return err
			}
		}
	}
	return nil
}

// FileReference quotes a path for attachment expansion in the prompt editor.
func FileReference(path string) string {
	if strings.ContainsFunc(path, unicode.IsSpace) || strings.HasPrefix(path, "\"") {
		return "@" + strconv.Quote(path)
	}
	return "@" + path
}

func files(draft string, cursor int, cwd string) []sdk.UIAutocompleteItem {
	if strings.HasPrefix(strings.TrimSpace(draft), "!") {
		return nil
	}
	var items []sdk.UIAutocompleteItem
	_ = FileReferences(draft, func(start, end int, token string) error {
		if cursor < start+1 || cursor > end {
			return nil
		}
		prefix := token[:cursor-start-1]
		if strings.HasPrefix(prefix, "\"") {
			if decoded, err := strconv.Unquote(prefix); err == nil {
				prefix = decoded
			} else {
				prefix = strings.TrimPrefix(prefix, "\"")
			}
		}
		for _, path := range matchingPaths(cwd, prefix) {
			text := FileReference(path)
			directory := strings.HasSuffix(path, "/")
			if !directory {
				text += " "
			}
			at := start + len(text)
			if directory && strings.HasSuffix(text, "\"") {
				at-- // Continue typing inside the quotes of a directory reference.
			}
			items = append(items, sdk.UIAutocompleteItem{
				Value: path, Label: "@" + path, Continue: directory,
				Edit: &sdk.UIAutocompleteEdit{Start: start, End: end, Text: text, Cursor: &at},
			})
		}
		return nil
	})
	return items
}

func matchingPaths(cwd, prefix string) []string {
	dir, name := filepath.Split(prefix)
	resolved := dir
	if strings.HasPrefix(dir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil
		}
		resolved = filepath.Join(home, dir[2:])
	} else if !filepath.IsAbs(dir) {
		resolved = filepath.Join(cwd, dir)
	}
	if resolved == "" {
		resolved = "."
	}
	files, err := os.ReadDir(resolved)
	if err != nil {
		return nil
	}
	var names, partial []string
	name = strings.ToLower(name)
	for _, file := range files {
		base := file.Name()
		if strings.HasPrefix(base, ".") && !strings.HasPrefix(name, ".") || strings.ContainsFunc(base, unicode.IsControl) {
			continue
		}
		if file.IsDir() {
			base += string(filepath.Separator)
		}
		lower := strings.ToLower(base)
		if strings.HasPrefix(lower, name) {
			names = append(names, dir+base)
		} else if strings.Contains(lower, name) {
			partial = append(partial, dir+base)
		}
	}
	return slices.Concat(names, partial)
}
