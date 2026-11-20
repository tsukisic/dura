package workspace

import (
	"slices"

	"github.com/tsukisic/gopi/agent"
)

// Subscribe attaches a listener to the workspace across session switches.
// A callback may observe state, enqueue input, update configuration, or abort.
// Run Close outside callbacks.
func (w *Workspace) Subscribe(handle func(agent.Event)) func() {
	if handle == nil {
		return func() {}
	}
	l := &listener{handle: handle}
	w.mu.Lock()
	if !w.closed {
		w.listeners = append(w.listeners, l)
	}
	w.mu.Unlock()
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if i := slices.Index(w.listeners, l); i >= 0 {
			w.listeners = slices.Delete(w.listeners, i, i+1)
		}
	}
}

func (w *Workspace) publish(event agent.Event) {
	w.mu.Lock()
	listeners := slices.Clone(w.listeners)
	w.mu.Unlock()
	for _, listener := range listeners {
		listener.handle(cloneEvent(event))
	}
}

func cloneEvent(event agent.Event) agent.Event {
	if event.Block != nil {
		block := *event.Block
		block.Arguments = slices.Clone(block.Arguments)
		event.Block = &block
	}
	if event.Message != nil {
		message := *event.Message
		message.Content = slices.Clone(message.Content)
		for i := range message.Content {
			block := &message.Content[i]
			block.Arguments = slices.Clone(block.Arguments)
		}
		event.Message = &message
	}
	if event.Usage != nil {
		usage := *event.Usage
		event.Usage = &usage
	}
	return event
}
