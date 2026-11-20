package durablesession

import (
	"crypto/rand"
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gopi/durable"
)

type generationStart struct {
	Request      requestState `json:"request"`
	SystemPrompt *string      `json:"systemPrompt,omitempty"`
}

func (s *Session) newRequest() (*pinnedTools, requestState) {
	// Called under mu. The first request is pinned before invoking input hooks.
	request := requestState{
		ID: rand.Text(), Model: s.model, System: s.system, Tools: s.specs,
		ToolExecution:   s.controls.ToolExecution(),
		ProviderVersion: providerVersion(s.provider), ProviderPinned: true,
	}
	pin := &pinnedTools{requestID: request.ID, provider: s.provider, bindings: s.catalog, done: make(chan struct{})}
	s.pin = pin
	return pin, request
}

func readGenerationStart(task durable.Task) (generationStart, error) {
	var start generationStart
	if len(task.Input) > 0 {
		if err := json.Unmarshal(task.Input, &start); err != nil {
			return start, fmt.Errorf("decode agent start: %w", err)
		}
	}
	return start, nil
}
