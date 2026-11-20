package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
)

const (
	UIConfigure         UIMethod = "configure"
	UIResetAutocomplete UIMethod = "resetAutocomplete"
	UIReset             UIMethod = "reset"
	UIDismiss           UIMethod = "dismiss"
	UIFooter            UIMethod = "setFooter"
	UIEntry             UIMethod = "showEntry"
	UIComponent         UIMethod = "component"

	UIActionType = "extension_ui_action"
)

// UIPresentation is display-only text. Frontends handle wrapping and styling.
type UIPresentation struct {
	Title string   `json:"title,omitempty"`
	Lines []string `json:"lines,omitempty"`
}

type UIChoice struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

type UIShortcut struct {
	Key         string `json:"key"`
	Description string `json:"description,omitempty"`
}

type UIRenderer struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

type UIInputEditor struct {
	Prompt      *string  `json:"prompt,omitempty"`
	Placeholder *string  `json:"placeholder,omitempty"`
	Keys        []string `json:"keys,omitempty"`
}

// UIConfig declares the surfaces owned by one extension process instance.
type UIConfig struct {
	Autocomplete *UIAutocomplete `json:"autocomplete,omitempty"`
	Shortcuts    []UIShortcut    `json:"shortcuts,omitempty"`
	Renderers    []UIRenderer    `json:"renderers,omitempty"`
	Footer       *UIPresentation `json:"footer,omitempty"`
	Editor       *UIInputEditor  `json:"editor,omitempty"`
}

var uiKey = regexp.MustCompile(`^(?:(?:ctrl|alt|shift|super)\+)*(?:[a-z0-9]|f(?:[1-9]|1[0-2])|enter|esc|tab|space|backspace|delete|insert|home|end|up|down|left|right|pgup|pgdown)$`)

func splitUIKey(key string) ([]string, string) {
	if key == "+" {
		return nil, key
	}
	if prefix, ok := strings.CutSuffix(key, "++"); ok {
		return strings.Split(prefix, "+"), "+"
	}
	parts := strings.Split(key, "+")
	return parts[:len(parts)-1], parts[len(parts)-1]
}

// NormalizeUIKey canonicalizes the names shared by frontend clients.
func NormalizeUIKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	key = strings.NewReplacer("escape", "esc", "return", "enter", "pageup", "pgup", "pagedown", "pgdown").Replace(key)
	mods, base := splitUIKey(key)
	slices.SortFunc(mods, func(a, b string) int {
		order := []string{"ctrl", "alt", "shift", "super"}
		return slices.Index(order, a) - slices.Index(order, b)
	})
	return strings.Join(append(mods, base), "+")
}

// Empty reports whether the process declared any advanced UI surfaces.
func (c *UIConfig) Empty() bool {
	return c == nil || len(c.Shortcuts) == 0 && len(c.Renderers) == 0 && c.Footer == nil && c.Editor == nil && c.Autocomplete == nil
}

// Validate canonicalizes and checks declared keys and renderer selectors.
func (c *UIConfig) Validate() error {
	if c.Empty() {
		return nil
	}
	if c.Autocomplete != nil {
		if err := c.Autocomplete.validate(); err != nil {
			return err
		}
	}
	keys := make(map[string]bool)
	addKey := func(key string, shortcut bool) error {
		mods, base := splitUIKey(key)
		r, _ := utf8.DecodeRuneInString(base)
		printable := utf8.RuneCountInString(base) == 1 && unicode.IsPrint(r)
		validEditor := !shortcut && printable && uiKey.MatchString(strings.Join(append(slices.Clone(mods), "a"), "+"))
		if !(uiKey.MatchString(key) || validEditor) || len(slices.Compact(slices.Clone(mods))) != len(mods) ||
			(shortcut && len(mods) == 0 && !(strings.HasPrefix(key, "f") && len(key) > 1)) || keys[key] {
			return fmt.Errorf("invalid or duplicate UI key %q", key)
		}
		keys[key] = true
		return nil
	}
	for i := range c.Shortcuts {
		binding := &c.Shortcuts[i]
		binding.Key = NormalizeUIKey(binding.Key)
		if err := addKey(binding.Key, true); err != nil {
			return err
		}
	}
	if c.Editor != nil {
		for i, key := range c.Editor.Keys {
			key = NormalizeUIKey(key)
			c.Editor.Keys[i] = key
			if err := addKey(key, false); err != nil {
				return err
			}
		}
	}
	renderers := make(map[UIRenderer]bool)
	for _, renderer := range c.Renderers {
		switch renderer.Kind {
		case "message", "entry", "toolCall", "toolResult":
		default:
			return fmt.Errorf("unknown UI renderer kind %q", renderer.Kind)
		}
		if strings.TrimSpace(renderer.Name) == "" || renderers[renderer] {
			return fmt.Errorf("invalid or duplicate UI renderer %+v", renderer)
		}
		renderers[renderer] = true
	}
	return nil
}

// UITranscriptEntry describes a frontend-only row emitted by an extension.
type UITranscriptEntry struct {
	CustomType   string          `json:"customType"`
	Data         json.RawMessage `json:"data,omitempty"`
	Presentation UIPresentation  `json:"presentation"`
}

// UIAction carries a user gesture or a transcript snapshot to a process.
type UIAction struct {
	Autocomplete *UIAutocompleteQuery `json:"autocomplete,omitempty"`
	*UIRenderContext
	Kind       string             `json:"kind"`
	Key        string             `json:"key,omitempty"`
	Text       string             `json:"text,omitempty"`
	ConfigID   string             `json:"configId,omitempty"`
	Draft      string             `json:"draft,omitempty"`
	Name       string             `json:"name,omitempty"`
	EntryID    string             `json:"entryId,omitempty"`
	Entry      *UITranscriptEntry `json:"entry,omitempty"`
	Message    *agent.Message     `json:"message,omitempty"`
	Call       *agent.Block       `json:"call,omitempty"`
	ToolCallID string             `json:"toolCallId,omitempty"`
	Output     string             `json:"output,omitempty"`
	Error      string             `json:"error,omitempty"`
}

// UIRenderContext is the serializable frontend state for a text renderer.
type UIRenderContext struct {
	Width            int             `json:"width"`
	Theme            UITheme         `json:"theme"`
	Expanded         bool            `json:"expanded"`
	IsPartial        bool            `json:"isPartial"`
	Args             json.RawMessage `json:"args,omitempty"`
	ArgsComplete     bool            `json:"argsComplete"`
	ExecutionStarted bool            `json:"executionStarted"`
	IsError          bool            `json:"isError"`
	CWD              string          `json:"cwd,omitempty"`
}

type UITheme struct {
	Name   string            `json:"name,omitempty"`
	Colors map[string]string `json:"colors,omitempty"`
}

type UIActionResult struct {
	Suggestions  *[]UIAutocompleteItem `json:"suggestions,omitempty"`
	Presentation *UIPresentation       `json:"presentation,omitempty"`
	Draft        *string               `json:"draft,omitempty"`
	Submit       bool                  `json:"submit,omitempty"`
	Restore      bool                  `json:"restore,omitempty"`
	PassThrough  bool                  `json:"passThrough,omitempty"`
}

type UIActionHandler func(context.Context, UIAction) (UIActionResult, error)

// Invoke calls the owning process for a gesture or registered renderer.
func (c *UICall) Invoke(ctx context.Context, action UIAction) (UIActionResult, error) {
	config := c.Request.Config
	if c.action == nil || config == nil {
		return UIActionResult{}, errors.New("extension UI scope has no actions")
	}
	allowed := false
	timeout := 30 * time.Second
	switch action.Kind {
	case UIAutocompleteAction:
		allowed = c.HasAutocomplete() && action.Autocomplete != nil && action.Autocomplete.UIAutocompleteInput.Validate() == nil
		timeout = autocompleteTimeout
	case "shortcut":
		action.Key = NormalizeUIKey(action.Key)
		allowed = slices.ContainsFunc(config.Shortcuts, func(binding UIShortcut) bool { return binding.Key == action.Key })
	case "editor":
		if action.ConfigID != "" && action.ConfigID != c.Request.ID {
			return UIActionResult{}, errors.New("extension UI editor configuration changed")
		}
		action.ConfigID = c.Request.ID
		action.Key = NormalizeUIKey(action.Key)
		allowed = config.Editor != nil && slices.Contains(config.Editor.Keys, action.Key)
	default:
		allowed = slices.Contains(config.Renderers, UIRenderer{Kind: action.Kind, Name: action.Name})
		timeout = 300 * time.Millisecond
	}
	if !allowed {
		return UIActionResult{}, errors.New("extension UI action is not registered")
	}
	if err := c.Context.Err(); err != nil {
		return UIActionResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	stop := context.AfterFunc(c.Context, cancel)
	defer stop()
	defer cancel()
	if action.Kind == UIAutocompleteAction && c.AutocompleteContext != nil {
		stopAutocomplete := context.AfterFunc(c.AutocompleteContext, cancel)
		defer stopAutocomplete()
	}
	result, err := c.action(ctx, action)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = c.Context.Err()
	}
	if err == nil && action.Kind == UIAutocompleteAction && !c.HasAutocomplete() {
		err = context.Canceled
	}
	return result, err
}
