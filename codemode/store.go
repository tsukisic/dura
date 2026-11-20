package codemode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/tsukisic/gopi/durable"
)

const (
	maxStoreValueBytes = 256 * 1024
	maxStoreBytes      = 1024 * 1024
)

// Store is the JSON state for one conversation or branch. Load returns a
// detached snapshot. Apply merges a successful script's writes atomically.
// A nil raw value deletes its key. A raw JSON null stores null.
type Store interface {
	Load(context.Context) (map[string]json.RawMessage, error)
	Apply(context.Context, map[string]json.RawMessage) error
}

type memoryStore struct {
	mu     sync.Mutex
	values map[string]json.RawMessage
}

// NewMemoryStore creates isolated state that can be shared across catalog
// reloads within the same conversation.
func NewMemoryStore() Store { return &memoryStore{} }

func (s *memoryStore) Load(ctx context.Context) (map[string]json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshot := make(map[string]json.RawMessage, len(s.values))
	for key, value := range s.values {
		snapshot[key] = bytes.Clone(value)
	}
	return snapshot, nil
}

func (s *memoryStore) Apply(ctx context.Context, writes map[string]json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	next, err := mergeValues(s.values, writes)
	if err == nil {
		s.values = next
	}
	return err
}

type durableStore struct {
	runtime *durable.Runtime
	doc     durable.DocumentDefinition
}

// NewDurableStore binds the store to one session or branch in an existing
// SQLite runtime. Reopening it with the same key restores its committed values.
func NewDurableStore(runtime *durable.Runtime, sessionKey string) (Store, error) {
	if runtime == nil || sessionKey == "" {
		return nil, errors.New("codemode: a durable store requires a runtime and session key")
	}
	return &durableStore{runtime: runtime, doc: durable.DocumentDefinition{
		Key: "gopi.codemode.store/" + sessionKey, Version: 1,
	}}, nil
}

func (s *durableStore) Load(ctx context.Context) (map[string]json.RawMessage, error) {
	return storedValues(s.runtime.Snapshot(ctx, s.doc))
}

func (s *durableStore) Apply(ctx context.Context, writes map[string]json.RawMessage) error {
	return s.runtime.Transaction(ctx, func(tx *durable.Tx) error {
		values, err := storedValues(tx.Document(s.doc))
		if err != nil {
			return err
		}
		values, err = mergeValues(values, writes)
		if err != nil {
			return err
		}
		return tx.PutDocument(s.doc, values)
	})
}

func storedValues(doc durable.Document, err error) (map[string]json.RawMessage, error) {
	if errors.Is(err, durable.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var values map[string]json.RawMessage
	err = json.Unmarshal(doc.Value, &values)
	return values, err
}

func mergeValues(values, writes map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	merged := make(map[string]json.RawMessage, len(values)+len(writes))
	for key, value := range values {
		merged[key] = value
	}
	for key, value := range writes {
		if value == nil {
			delete(merged, key)
			continue
		}
		merged[key] = bytes.Clone(value)
	}
	total := 0
	for key, value := range merged {
		if len(value) > maxStoreValueBytes || !json.Valid(value) {
			return nil, fmt.Errorf("codemode: invalid or oversized stored value for %q", key)
		}
		total += len(key) + len(value)
		if total > maxStoreBytes {
			return nil, errors.New("codemode: session store exceeds its byte limit")
		}
	}
	return merged, nil
}

func (r *execution) loadStore() (map[string]json.RawMessage, error) {
	if r.effects == nil {
		return r.tool.store.Load(r.ctx)
	}
	data, err := r.effects.Snapshot(r.ctx, func() (any, error) {
		return r.tool.store.Load(r.ctx)
	})
	if err != nil {
		return nil, err
	}
	var snapshot map[string]json.RawMessage
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, err
	}
	return snapshot, nil
}

func (r *execution) applyStore(writes map[string]json.RawMessage) error {
	_, commitsWithResult := r.tool.store.(*transcriptStore)
	if commitsWithResult && r.effects == nil {
		return nil
	}
	if r.effects == nil {
		if len(writes) == 0 {
			return nil
		}
		return r.tool.store.Apply(r.ctx, writes)
	}
	// Keep deletion and an explicitly stored JSON null distinct in the
	// effect identity. Reapplying the same snapshot delta is idempotent.
	type change struct {
		Value json.RawMessage `json:"value,omitempty"`
	}
	delta := make(map[string]change, len(writes))
	for key, value := range writes {
		delta[key] = change{Value: value}
	}
	outcome, err := r.effects.FinalEffect(r.ctx, durable.ToolCall{
		Name: "codemode.store", Arguments: delta, Replay: durable.ReplaySafe,
	}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
		if commitsWithResult || len(writes) == 0 {
			return nil, nil
		}
		return nil, r.tool.store.Apply(ctx, writes)
	})
	if err != nil {
		return err
	}
	if outcome.Status != durable.ToolCompleted {
		return errors.New(outcome.Error)
	}
	return nil
}
