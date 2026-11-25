package workspace

import (
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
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
		listener.handle(transcript.CloneEvent(event))
	}
}
