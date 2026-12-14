// Package codingtools provides Pi-style filesystem and shell tools for Dura agents.
package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
)

type tool struct {
	spec agent.ToolSpec
	cwd  string
	run  func(context.Context, string, json.RawMessage, func(string)) ([]agent.Block, error)
}

func (t tool) Spec() agent.ToolSpec {
	spec := t.spec
	spec.Parameters = slices.Clone(spec.Parameters)
	return spec
}

func (t tool) ReplaySafe() bool {
	return isReadOnlyToolName(t.spec.Name)
}

func (t tool) DurableToolVersion() string { return "1/" + t.cwd }

func (t tool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := validateObjectArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	return t.run(ctx, t.cwd, args, update)
}

func isReadOnlyToolName(name string) bool {
	switch name {
	case "read", "grep", "find", "ls":
		return true
	default:
		return false
	}
}

func validateObjectArgs(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return nil, errors.New("tool arguments must be a JSON object")
	}
	return raw, nil
}

func decodeReadArgs(raw json.RawMessage) (string, *float64, *float64, error) {
	var args struct {
		Path   *string
		Offset *float64
		Limit  *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", nil, nil, err
	}
	path, err := requireString(args.Path, "path")
	return path, args.Offset, args.Limit, err
}

func decodeWriteArgs(raw json.RawMessage) (string, string, error) {
	var args struct {
		Path    *string
		Content *string
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", "", err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return "", "", err
	}
	content, err := requireString(args.Content, "content")
	return path, content, err
}

func decodeEditArgs(raw json.RawMessage) (string, []editInput, error) {
	var args struct {
		Path  *string
		Edits json.RawMessage
		editInput
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return "", nil, err
	}
	edits, err := parseEdits(args.Edits, args.editInput)
	return path, edits, err
}

func decodeLSArgs(raw json.RawMessage) (string, int, error) {
	var args struct {
		Path  string
		Limit *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", 0, err
	}
	return args.Path, resultLimit(args.Limit, 500), nil
}

func sortDirEntries(entries []os.DirEntry) {
	slices.SortStableFunc(entries, func(a, b os.DirEntry) int {
		return strings.Compare(strings.ToLower(a.Name()), strings.ToLower(b.Name()))
	})
}

// New returns tools bound to cwd in the requested order. A nil names slice
// selects Pi's default coding tools. An empty, non-nil slice selects none.
// grep and find use the rg and fd (or fdfind) executables on PATH.
func New(cwd string, names []string) ([]agent.Tool, error) {
	cwd, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	if names == nil {
		names = []string{"read", "bash", "edit", "write"}
	}
	result := make([]agent.Tool, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		t, ok := definitions[name]
		if !ok {
			return nil, fmt.Errorf("unknown coding tool %q", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate coding tool %q", name)
		}
		seen[name] = true
		t.cwd = cwd
		result = append(result, t)
	}
	return result, nil
}

func definition(name, description, properties, required string, run func(context.Context, string, json.RawMessage, func(string)) ([]agent.Block, error)) tool {
	return tool{
		spec: agent.ToolSpec{
			Name: name, Description: description,
			Parameters: json.RawMessage(`{"type":"object","properties":{` + properties + `},"required":[` + required + `]}`),
		},
		run: run,
	}
}

const (
	requiredPath = `"path":{"type":"string","description":"Relative or absolute file path"}`
	searchPath   = `"path":{"type":"string","description":"Search path (default: current directory)"}`
)

var definitions = map[string]tool{
	"read": definition("read", "Read a file or attach an image. Text reads return up to 2000 lines or 50KB. Use offset to continue.",
		requiredPath+`,"offset":{"type":"number","description":"First line to read (1-indexed)"},"limit":{"type":"number","description":"Maximum lines to read"}`, `"path"`, readTool),
	"write": definition("write", "Write a file, creating parent directories and replacing any existing contents.",
		requiredPath+`,"content":{"type":"string","description":"Complete new file contents"}`, `"path","content"`, writeTool),
	"edit": definition("edit", "Replace one or more unique, disjoint text blocks in one file. Each oldText matches against the original file.",
		requiredPath+`,"edits":{"type":"array","items":{"type":"object","properties":{"oldText":{"type":"string"},"newText":{"type":"string"}},"required":["oldText","newText"]}}`, `"path","edits"`, editTool),
	"bash": definition("bash", "Run a Bash command. Defaults to a 120s timeout; pass timeout explicitly for longer-running tasks. Returns the last 2000 lines or 50KB of combined output and saves the full output when truncated.",
		`"command":{"type":"string"},"timeout":{"type":"number","description":"Timeout in seconds (optional, default: 120)"}`, `"command"`, bashTool),
	"grep": definition("grep", "Search file contents with ripgrep. Includes hidden files, respects ignore rules, and reports file names and line numbers.",
		`"pattern":{"type":"string"},`+searchPath+`,"glob":{"type":"string"},"ignoreCase":{"type":"boolean"},"literal":{"type":"boolean"},"context":{"type":"number"},"limit":{"type":"number","description":"Maximum matches (default: 100)"}`,
		`"pattern"`, grepTool),
	"find": definition("find", "Find files by glob, respecting .gitignore and including hidden files. Returns paths relative to the search directory.",
		`"pattern":{"type":"string","description":"Glob relative to the search directory, or a basename glob at any depth"},`+searchPath+`,"limit":{"type":"number","description":"Maximum results (default: 1000)"}`, `"pattern"`, findTool),
	"ls": definition("ls", "List directory contents alphabetically, including dotfiles and a slash after directories.",
		searchPath+`,"limit":{"type":"number","description":"Maximum entries (default: 500)"}`, "", lsTool),
}

func textResult(text string) []agent.Block {
	return []agent.Block{{Type: "text", Text: text}}
}

func requireString(value *string, field string) (string, error) {
	if value == nil {
		return "", fmt.Errorf("%s must be a string", field)
	}
	return *value, nil
}

// ResolvePath resolves path relative to cwd using Dura's standard host path rules
// (stripping leading @, normalizing Unicode spaces, and expanding ~/ home paths).
func ResolvePath(cwd, path string) string {
	path = strings.TrimPrefix(path, "@")
	path = strings.Map(func(r rune) rune {
		if r == '\u00a0' || r >= '\u2000' && r <= '\u200a' || r == '\u202f' || r == '\u205f' || r == '\u3000' {
			return ' '
		}
		return r
	}, path)
	if path == "~" || strings.HasPrefix(path, "~"+string(filepath.Separator)) {
		if home, err := os.UserHomeDir(); err == nil {
			path = filepath.Join(home, path[1:])
		}
	}
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(cwd, path)
}

func resolvePath(cwd, path string) string {
	return ResolvePath(cwd, path)
}

// Limits are JSON numbers in Pi. Keep them in the safe integer range so
// commands can request one extra result and notices can suggest doubling.
func boundedCount(value float64) int {
	const maxCount = 1<<52 - 1
	return int(min(max(value, -maxCount), maxCount))
}

func resultLimit(value *float64, fallback int) int {
	if value == nil {
		return fallback
	}
	return max(1, boundedCount(math.Floor(*value)))
}
