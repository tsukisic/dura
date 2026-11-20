package autocomplete

import (
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
)

type attachmentLoader interface {
	LoadAttachment(string) (agent.Block, error)
}

func Builtin(input sdk.UIAutocompleteInput, convo sdk.Conversation, commands []sdk.Commands) []sdk.UIAutocompleteItem {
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

func slashCommands(prefix string, convo sdk.Conversation, commands []sdk.Commands) []sdk.UIAutocompleteItem {
	matching := make(map[string]bool)
	add := func(names ...string) {
		for _, name := range names {
			if name != "" && strings.HasPrefix(name, prefix) {
				matching[name] = true
			}
		}
	}
	add("help", "hotkeys", "settings", "config", "tree", "fork", "copy", "quit", "exit", "start")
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
		if _, ok := host.(interface {
			SavedSessions() ([]sdk.SavedSession, error)
		}); ok {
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
	items := make([]sdk.UIAutocompleteItem, 0, len(names))
	for _, name := range names {
		value := "/" + name
		items = append(items, sdk.UIAutocompleteItem{Value: value, Label: value, Description: commandHelp[name],
			Edit: &sdk.UIAutocompleteEdit{End: len(prefix) + 1, Text: value + " "}})
	}
	return items
}

var commandHelp = map[string]string{
	"reload": "Reload project resources and extensions", "resume": "Open a saved conversation",
	"tree": "Navigate the current conversation tree", "fork": "Start a branch from an earlier message",
	"compact": "Summarize older messages", "model": "Choose the active model", "thinking": "Set the reasoning level",
	"settings": "Change terminal and session settings", "help": "Show available commands and shortcuts",
	"new": "Start a conversation", "session": "Show current session details", "export": "Export the current transcript",
	"copy": "Copy the last assistant reply", "quit": "Exit GoPi", "hotkeys": "Show keyboard shortcuts",
}
