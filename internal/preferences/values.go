// Package preferences defines the settings shared by the CLI and terminal UI.
package preferences

import (
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gopi/session"
)

const (
	ShowThinking           = "showThinking"
	ExpandTools            = "expandTools"
	TUIMode                = "tuiMode"
	Theme                  = "theme"
	AutocompleteMaxVisible = "autocompleteMaxVisible"
	SteeringMode           = "steeringMode"
	FollowUpMode           = "followUpMode"
	AutoCompaction         = "autoCompaction"

	Fullscreen                    = "fullscreen"
	Regular                       = "regular"
	DefaultTheme                  = "default"
	DefaultAutocompleteMaxVisible = 6
)

type Values struct {
	ShowThinking, ExpandTools, AutoCompaction  bool
	TUIMode, Theme, SteeringMode, FollowUpMode string
	AutocompleteMaxVisible                     int
}

func Read(raw map[string]json.RawMessage) (Values, error) {
	p := Values{
		TUIMode: Fullscreen, Theme: DefaultTheme,
		AutocompleteMaxVisible: DefaultAutocompleteMaxVisible,
		SteeringMode:           session.QueueOne, FollowUpMode: session.QueueOne, AutoCompaction: true,
	}
	for _, key := range []string{ShowThinking, ExpandTools, TUIMode, Theme, AutocompleteMaxVisible, SteeringMode, FollowUpMode, AutoCompaction} {
		if value, ok := raw[key]; ok {
			if err := p.read(key, value); err != nil {
				return Values{}, err
			}
		}
	}
	return p, nil
}

// Set validates a change on a copy before the caller persists and publishes it.
func (p *Values) Set(key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return p.read(key, raw)
}

func (p *Values) read(key string, raw json.RawMessage) error {
	var dest any
	switch key {
	case ShowThinking:
		dest = &p.ShowThinking
	case ExpandTools:
		dest = &p.ExpandTools
	case TUIMode:
		dest = &p.TUIMode
	case Theme:
		dest = &p.Theme
	case AutocompleteMaxVisible:
		dest = &p.AutocompleteMaxVisible
	case SteeringMode:
		dest = &p.SteeringMode
	case FollowUpMode:
		dest = &p.FollowUpMode
	case AutoCompaction:
		dest = &p.AutoCompaction
	default:
		return fmt.Errorf("unknown setting %q", key)
	}
	if err := json.Unmarshal(raw, dest); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	switch key {
	case TUIMode:
		if p.TUIMode != Fullscreen && p.TUIMode != Regular {
			return fmt.Errorf("%s: use fullscreen or regular", key)
		}
	case AutocompleteMaxVisible:
		if p.AutocompleteMaxVisible < 1 {
			return fmt.Errorf("%s: enter a positive integer", key)
		}
	case SteeringMode, FollowUpMode:
		mode := *dest.(*string)
		if mode != session.QueueOne && mode != session.QueueAll {
			return fmt.Errorf("%s: use one-at-a-time or all", key)
		}
	}
	return nil
}
