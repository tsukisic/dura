package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/tsukisic/gopi/session"
)

// NewTranscriptStore binds Codemode to the selected ancestry. The engine
// commits state with the tool result so the same history can be reopened or
// forked at any entry. legacy supplies the pre-history sidecar, if present.
func NewTranscriptStore(branch func() ([]session.Entry, error), legacy func(context.Context) (map[string]json.RawMessage, error)) Store {
	return &transcriptStore{branch: branch, legacy: legacy}
}

type transcriptStore struct {
	branch func() ([]session.Entry, error)
	legacy func(context.Context) (map[string]json.RawMessage, error)
}

type storeDelta struct {
	Writes map[string]json.RawMessage `json:"set,omitempty"`
	Delete []string                   `json:"delete,omitempty"`
	Base   map[string]json.RawMessage `json:"base,omitempty"`
}

func (s *transcriptStore) Load(ctx context.Context) (map[string]json.RawMessage, error) {
	branch, err := s.branch()
	if err != nil {
		return nil, err
	}
	var values map[string]json.RawMessage
	if s.legacy != nil {
		values, err = s.legacy(ctx)
		if err != nil {
			return nil, err
		}
	}
	if values == nil {
		values = make(map[string]json.RawMessage)
	}
	for _, entry := range branch {
		if len(entry.ToolState) == 0 {
			continue
		}
		var delta storeDelta
		if err := json.Unmarshal(entry.ToolState, &delta); err != nil {
			return nil, err
		}
		if delta.Base != nil {
			values = delta.Base
		}
		for key, value := range delta.Writes {
			values[key] = value
		}
		for _, key := range delta.Delete {
			delete(values, key)
		}
	}
	return values, ctx.Err()
}

func (*transcriptStore) Apply(context.Context, map[string]json.RawMessage) error {
	return errors.New("codemode: transcript writes require a tool result")
}

func (s *transcriptStore) delta(ctx context.Context, snapshot, writes map[string]json.RawMessage) (json.RawMessage, error) {
	delta := storeDelta{Writes: make(map[string]json.RawMessage)}
	for key, value := range writes {
		if value == nil {
			delta.Delete = append(delta.Delete, key)
		} else {
			delta.Writes[key] = value
		}
	}
	// Capture a legacy baseline the first time this branch uses it so that
	// later forks include the inherited data without copying the sidecar.
	if s.legacy != nil && len(snapshot) != 0 {
		legacy, err := s.legacy(ctx)
		if err != nil {
			return nil, err
		}
		if len(legacy) != 0 {
			branch, err := s.branch()
			if err != nil {
				return nil, err
			}
			delta.Base = snapshot
			for _, entry := range branch {
				if len(entry.ToolState) > 0 {
					delta.Base = nil
					break
				}
			}
		}
	}
	if len(writes) == 0 && len(delta.Base) == 0 {
		return nil, nil
	}
	slices.Sort(delta.Delete)
	return json.Marshal(delta)
}
