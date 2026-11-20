package extensions

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
)

// Flag declares a startup option owned by one process.
type Flag struct {
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Description string          `json:"description"`
	Default     json.RawMessage `json:"default"`
	Source      string          `json:"-"`
}

type flagBinding struct {
	flag    Flag
	process *process
}

var longFlagName = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)

func (h *Host) registerFlags(p *process, flags []Flag) error {
	for _, spec := range flags {
		if !longFlagName.MatchString(spec.Name) {
			return fmt.Errorf("extension %s: invalid flag name %q", p.path, spec.Name)
		}
		for _, b := range h.flags {
			if b.flag.Name == spec.Name {
				return fmt.Errorf("extension %s: flag --%s already declared by %s", p.path, spec.Name, b.flag.Source)
			}
		}
		if spec.Type == "boolean" {
			spec.Type = "bool"
		}
		if spec.Type != "string" && spec.Type != "bool" {
			return fmt.Errorf("extension %s: flag --%s requires type string or bool", p.path, spec.Name)
		}
		if len(spec.Default) == 0 {
			if spec.Type == "bool" {
				spec.Default = json.RawMessage("false")
			} else {
				spec.Default = json.RawMessage(`""`)
			}
		}
		var value any
		err := json.Unmarshal(spec.Default, &value)
		if err != nil || !validFlagValue(spec.Type, value) {
			return fmt.Errorf("extension %s: default for --%s must be %s", p.path, spec.Name, spec.Type)
		}
		spec.Source = p.path
		h.flags = append(h.flags, flagBinding{spec, p})
	}
	return nil
}

func validFlagValue(kind string, value any) bool {
	switch value.(type) {
	case string:
		return kind == "string"
	case bool:
		return kind == "bool"
	default:
		return false
	}
}

// Flags returns declarations from initialize in process order.
func (h *Host) Flags() []Flag {
	flags := make([]Flag, 0, len(h.flags))
	for _, b := range h.flags {
		spec := b.flag
		spec.Default = slices.Clone(spec.Default)
		flags = append(flags, spec)
	}
	return flags
}

// FlagOverrides holds explicitly provided values indexed by extension path.
type FlagOverrides map[string]map[string]any

// SetFlags supplies each process with resolved invocation values before discovery.
func (h *Host) SetFlags(ctx context.Context, overrides FlagOverrides) error {
	byProcess := make(map[*process]map[string]any)
	for _, b := range h.flags {
		value, ok := overrides[b.flag.Source][b.flag.Name]
		if !ok {
			_ = json.Unmarshal(b.flag.Default, &value)
		}
		if !validFlagValue(b.flag.Type, value) {
			return fmt.Errorf("extension %s: value for --%s must be %s", b.flag.Source, b.flag.Name, b.flag.Type)
		}
		if byProcess[b.process] == nil {
			byProcess[b.process] = make(map[string]any)
		}
		byProcess[b.process][b.flag.Name] = value
	}
	for _, p := range h.processes {
		if values := byProcess[p]; values != nil {
			callCtx, cancel := context.WithTimeout(ctx, startupTimeout)
			var result struct{}
			err := p.call(callCtx, "flags/set", struct {
				Values map[string]any `json:"values"`
			}{values}, &result, nil)
			cancel()
			if err != nil {
				return err
			}
		}
	}
	return nil
}
