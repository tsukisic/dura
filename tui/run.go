// Package tui runs the GoPi Bubble Tea frontend against an SDK conversation.
package tui

import (
	"context"
	"io"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/tui"
	"github.com/tsukisic/gopi/sdk"
)

// Options configures one terminal frontend.
type Options struct {
	// UI hosts extension requests and is closed when the frontend exits.
	UI *sdk.UI
	// Regular uses the terminal's main screen. The zero value uses the
	// alternate screen.
	Regular bool
}

// Run displays the conversation and sends any initial messages as startup
// prompts. Cancel ctx to stop the frontend. The caller owns the conversation
// and the input and output streams.
func Run(ctx context.Context, conversation sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, commands ...sdk.Commands) error {
	return RunWithUI(ctx, conversation, input, output, initial, nil, commands...)
}

// RunWithUI also displays extension requests from ui. The frontend closes ui
// when it exits. Commands can also supply theme colors and keybindings through
// ThemeColors() map[string]string and Keybindings() map[string]string. A host
// can enable @file attachments with LoadAttachment(string) (agent.Block, error)
// and resolve prompt templates with ExpandPromptInput(string) (string, bool).
func RunWithUI(ctx context.Context, conversation sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, ui *sdk.UI, commands ...sdk.Commands) error {
	return RunWithOptions(ctx, conversation, input, output, initial, Options{UI: ui}, commands...)
}

// RunWithOptions displays the conversation with the selected screen and
// extension UI. The caller owns the conversation and both streams.
func RunWithOptions(ctx context.Context, conversation sdk.Conversation, input io.Reader, output io.Writer, initial []agent.Message, options Options, commands ...sdk.Commands) error {
	return tui.Run(ctx, conversation, input, output, initial, options.UI, options.Regular, commands...)
}
