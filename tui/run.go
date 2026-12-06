// Package tui runs the GoPi Bubble Tea frontend against an SDK conversation.
package tui

import (
	"context"
	"io"

	"github.com/tsukisic/dura/agent"
	terminal "github.com/tsukisic/dura/internal/tui"
	"github.com/tsukisic/dura/sdk"
)

// Options configures one terminal frontend.
type Options struct {
	// UI hosts local dialogs and is closed when the frontend exits.
	UI *UI
	// Regular uses the terminal's main screen. The zero value uses the
	// alternate screen.
	Regular bool
}

// Run displays the conversation and sends any initial messages as startup
// prompts. Cancel ctx to stop the frontend. The caller owns the conversation
// and the input and output streams.
func Run(ctx context.Context, conversation sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, commands ...sdk.Commands) error {
	return RunWithOptions(ctx, conversation, input, output, initial, Options{}, commands...)
}

// RunWithOptions displays the conversation with the selected screen and
// dialog host. The caller owns the conversation and both streams.
func RunWithOptions(ctx context.Context, conversation sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, options Options, commands ...sdk.Commands) error {
	var dialogs func(context.Context, func(terminal.Dialog))
	if options.UI != nil {
		defer options.UI.Close()
		dialogs = options.UI.dialogSource()
	}
	return terminal.Run(ctx, conversation, input, output, initial, dialogs, options.Regular, commands...)
}

func (u *UI) dialogSource() func(context.Context, func(terminal.Dialog)) {
	requests := u.Requests()
	return func(ctx context.Context, show func(terminal.Dialog)) {
		for {
			select {
			case <-ctx.Done():
				return
			case <-u.Done():
				return
			case call := <-requests:
				request := call.Request
				show(terminal.Dialog{
					Context: call.Context, ID: request.ID, Title: request.Title, Options: request.Options,
					Input: request.Method == UIInput, Password: request.Password,
					Respond: func(value *string) {
						call.Respond(UIResponse{Cancelled: value == nil, Value: value})
					},
				})
			}
		}
	}
}
