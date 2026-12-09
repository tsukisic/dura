package autocomplete

import (
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
)

type attachmentLoader interface {
	LoadAttachment(string) (agent.Block, error)
}

func Builtin(input Input, convo sdk.Conversation, commands []sdk.Commands) []Item {
	if prefix, slash := SlashPrefix(input.Draft); slash {
		return slashCommands(prefix, convo, commands)
	}
	var cwd string
	var attachments bool
	for _, host := range commands {
		if host, ok := host.(interface{ WorkingDirectory() string }); ok && cwd == "" {
			cwd = host.WorkingDirectory()
		}
		if _, ok := host.(attachmentLoader); ok {
			attachments = true
		}
	}
	if attachments {
		return files(input.Draft, input.Cursor, cwd)
	}
	return nil
}

// SlashPrefix recognizes a draft containing only a slash command name or prefix.
func SlashPrefix(draft string) (string, bool) {
	prefix, slash := strings.CutPrefix(draft, "/")
	return prefix, slash && !strings.ContainsRune(prefix, '/') && !strings.ContainsFunc(prefix, unicode.IsSpace)
}

func slashCommands(prefix string, convo sdk.Conversation, commands []sdk.Commands) []Item {
	matching := make(map[string]bool)
	add := func(names ...string) {
		for _, name := range names {
			if name != "" && strings.HasPrefix(name, prefix) {
				matching[name] = true
			}
		}
	}
	add("hotkeys", "settings", "tree", "fork", "copy", "quit", "debug", "tasks")
	if _, ok := convo.(sdk.Compactor); ok {
		add("compact")
	}
	if _, ok := convo.(sdk.Resumer); ok {
		add("resume")
	}
	if _, ok := convo.(interface{ SetModel(string) error }); ok {
		add("model")
	}
	for _, host := range commands {
		if host == nil {
			continue
		}
		if _, ok := host.(sdk.SavedSessionHost); ok {
			add("resume")
		}
		if _, ok := host.(interface {
			SetRPCModel(string, string) (provider.Model, error)
		}); ok {
			add("model")
		}
		if commands, ok := host.(interface{ AutocompleteNames() []string }); ok {
			add(commands.AutocompleteNames()...)
		} else {
			add(host.Names()...)
		}
	}
	names := slices.Sorted(maps.Keys(matching))
	items := make([]Item, 0, len(names))
	for _, name := range names {
		value := "/" + name
		items = append(items, Item{Value: value, Label: value, Description: CommandDescription(name),
			Edit: &Edit{End: len(prefix) + 1, Text: value + " "}})
	}
	return items
}

// CommandDescription returns the short help description for a built-in, host,
// or skill slash command, or "" when none is registered.
func CommandDescription(name string) string {
	if desc := commandHelp[name]; desc != "" {
		return desc
	}
	if strings.HasPrefix(name, "skill:") {
		if skill := strings.TrimPrefix(name, "skill:"); skill != "" {
			return "Run skill " + skill
		}
	}
	return ""
}

var commandHelp = map[string]string{
	"resume":   "Continue interrupted work. Use /resume list for saved sessions",
	"tasks":    "Inspect, signal, or cancel durable work",
	"tree":     "Navigate the current conversation tree",
	"fork":     "Start a branch from an earlier message",
	"compact":  "Summarize older messages",
	"model":    "Choose the active model",
	"effort":   "Choose the reasoning effort",
	"settings": "Change terminal and session settings",
	"debug":    "Save local terminal diagnostics",
	"new":      "Start a conversation",
	"clone":    "Clone this session to a new file",
	"name":     "Show or set the session display name",
	"mode":     "Show or switch execution policy (sandbox, backend, net, agents)",
	"rewind":   "Rewind the conversation branch to an earlier turn or entry",
	"trace":    "Show execution trace for this session",
	"trust":    "Manage project folder trust",
	"session":  "Show current session details",
	"export":   "Export the current transcript",
	"copy":     "Copy the last assistant reply",
	"quit":     "Exit Dura",
	"hotkeys":  "Show keyboard shortcuts",
	"agents":   "Inspect durable subagent tree and live progress",
}
