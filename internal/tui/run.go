// Package tui runs the GoPi terminal frontend against an SDK conversation.
package tui

import (
	"context"
	"io"
	"sync"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

// Run opens the terminal frontend and hosts local dialogs.
func Run(ctx context.Context, c sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, dialogs func(context.Context, func(Dialog)), regular bool, commands ...sdk.Commands) error {
	ctx, cancel := context.WithCancel(ctx)
	inbox := &inbox{ready: make(chan struct{}, 1)}
	if dialogs != nil {
		go dialogs(ctx, func(dialog Dialog) {
			inbox.post(dialogRequest{dialog})
		})
	}
	detach := c.Subscribe(func(event agent.Event) {
		inbox.post(event)
	})
	defer func() {
		detach()
		cancel()
	}()

	m := newModel(ctx, c, inbox, initial, commands)
	m.regularScreen = regular
	program := tea.NewProgram(m, tea.WithContext(ctx), tea.WithInput(input), tea.WithOutput(output))
	_, err := program.Run()
	return err
}

// SDK listeners may run synchronously under an engine's event lock. Post
// without waiting for Tea, and deliver events and operation results in order.
type inbox struct {
	mu    sync.Mutex
	ready chan struct{}
	queue []tea.Msg
}

type inboxBatch []tea.Msg

func (i *inbox) post(msg tea.Msg) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.queue = append(i.queue, msg)
	select {
	case i.ready <- struct{}{}:
	default:
	}
}

func (i *inbox) wait(ctx context.Context) tea.Cmd {
	return func() tea.Msg {
		select {
		case <-ctx.Done():
			return nil
		case <-i.ready:
			i.mu.Lock()
			defer i.mu.Unlock()
			batch := i.queue
			i.queue = nil
			return inboxBatch(batch)
		}
	}
}
