package cli

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk"
)

// Print runs prompts sequentially. JSON mode streams the same execution events
// consumed by embedded clients; text mode emits the final assistant reply.
func Print(ctx context.Context, conversation sdk.Conversation, prompts []agent.Message, output io.Writer, jsonMode bool) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if jsonMode {
		detach := rpc.WriteEvents(conversation, output, cancel)
		defer detach()
	}
	if pending, ok := conversation.(interface {
		HasPending() bool
		Resume(context.Context) error
	}); ok && pending.HasPending() {
		if err := pending.Resume(ctx); err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
	}
	for _, prompt := range prompts {
		err := conversation.PromptMessage(ctx, prompt)
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err != nil {
			return err
		}
	}
	if jsonMode {
		return nil
	}
	messages := conversation.Messages()
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != "assistant" {
			continue
		}
		var text strings.Builder
		for _, block := range messages[i].Content {
			if block.Type == "text" {
				text.WriteString(block.Text)
			}
		}
		_, err := fmt.Fprintln(output, text.String())
		return err
	}
	return nil
}
