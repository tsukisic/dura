package workspace

import (
	"context"
	"errors"
	"fmt"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
)

// Queue reads or clears the currently selected backend's pending inputs.
func (w *Workspace) Queue(ctx context.Context, clear bool) (sdk.Queue, error) {
	return w.selected().Queue(ctx, clear)
}

func (w *Workspace) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	return w.Compact(transcript.WithCompactionInstructions(ctx, instructions), keepLast)
}

// RecordBashFor waits for the model operation to settle before appending the
// result, so a shell completion cannot split an assistant/tool exchange.
func (w *Workspace) RecordBashFor(ctx context.Context, path string, record transcript.BashRecord) error {
	for {
		w.mu.Lock()
		active := w.active
		w.mu.Unlock()
		if active != nil && active.done != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-active.done:
			}
			continue
		}
		if active != nil {
			return sdk.ErrBusy
		}
		err := w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
			if w.Path() != path {
				return fmt.Errorf("the active session changed while bash was running")
			}
			return current.RecordBash(ctx, record)
		})
		if !errors.Is(err, sdk.ErrBusy) {
			return err
		}
		w.mu.Lock()
		busy := w.active != nil
		w.mu.Unlock()
		if !busy {
			return err
		}
	}
}

func (w *Workspace) Controls() *sdk.Controls { return w.cfg.Controls }

func (w *Workspace) SteerMessage(message agent.Message) error {
	return w.selected().SteerMessage(message)
}

func (w *Workspace) FollowUpMessage(message agent.Message) error {
	return w.selected().FollowUpMessage(message)
}
