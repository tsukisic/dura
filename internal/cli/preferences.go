package cli

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
)

func (o options) configuredPreferences(res *resources.Resources) (preferences.Values, error) {
	raw := res.Settings
	if o.tuiModeExplicit {
		raw = maps.Clone(res.Settings)
		mode := o.tuiMode
		if mode == "" {
			mode = preferences.Fullscreen
		}
		raw[preferences.TUIMode], _ = json.Marshal(mode)
	}
	return preferences.Read(raw)
}

func applyGenerationPreferences(controls *sdk.Controls, old *preferences.Values, next preferences.Values) {
	if old == nil || old.SteeringMode != next.SteeringMode {
		_ = controls.SetQueueMode(true, next.SteeringMode)
	}
	if old == nil || old.FollowUpMode != next.FollowUpMode {
		_ = controls.SetQueueMode(false, next.FollowUpMode)
	}
	if old == nil || old.AutoCompaction != next.AutoCompaction {
		controls.SetAutoCompaction(next.AutoCompaction)
	}
}

func (c *commandSet) Preferences() preferences.Values {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p := c.preferences
	w := c.session
	controls := w.Controls()
	p.SteeringMode, p.FollowUpMode = controls.QueueModes()
	p.AutoCompaction = controls.AutoCompaction()
	return p
}

func (c *commandSet) PreferenceOverride(key string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.preferenceOverride(key)
}

func (c *commandSet) preferenceOverride(key string) string {
	switch {
	case key == preferences.TUIMode && c.tuiModeExplicit:
		return "--tui-mode"
	case c.res.ProjectSetting(key):
		return "project settings"
	default:
		return ""
	}
}

func (c *commandSet) SavePreference(key string, value any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if source := c.preferenceOverride(key); source != "" {
		return fmt.Errorf("%s is set by %s", key, source)
	}
	next := c.preferences
	if err := next.Set(key, value); err != nil {
		return err
	}
	if err := resources.SetUserSetting(c.res.Home, key, value); err != nil {
		return err
	}
	// Reapply an explicitly selected generation setting even if a UI
	// command temporarily changed its live value.
	w := c.session
	controls := w.Controls()
	switch key {
	case preferences.SteeringMode:
		_ = controls.SetQueueMode(true, next.SteeringMode)
	case preferences.FollowUpMode:
		_ = controls.SetQueueMode(false, next.FollowUpMode)
	case preferences.AutoCompaction:
		controls.SetAutoCompaction(next.AutoCompaction)
	}
	c.preferences = next
	return nil
}
