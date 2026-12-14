package daemon

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

func (h *connSessionHandle) Steer(ctx context.Context, msg agent.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.requireDriverForQueue(); err != nil {
		return err
	}
	s, ok := h.entry.session.(interface{ SteerMessage(agent.Message) error })
	if !ok {
		return errors.New("daemon: session does not accept steering input")
	}
	return s.SteerMessage(msg)
}

func (h *connSessionHandle) Running() bool { return h.TurnDone() != nil }

func (h *connSessionHandle) TurnDone() <-chan struct{} {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	return h.entry.turnDone
}

func (h *connSessionHandle) LocalSnapshot(ctx context.Context) (acp.LocalSnapshot, error) {
	if err := h.requireAttached(); err != nil {
		return acp.LocalSnapshot{}, err
	}
	sess := h.entry.session
	snap := acp.LocalSnapshot{CWD: sess.CWD(), Running: h.Running()}
	if ext, ok := sess.(slashCommandSession); ok {
		state := ext.TranscriptStateSnapshot()
		snap.Entries, snap.Head, snap.Messages = state.Entries, state.Head, state.Messages
	} else {
		snap.Entries, snap.Head, snap.Messages = sess.Entries(), sess.Head(), sess.Messages()
	}
	if status, ok := sess.(sdk.SessionStatusProvider); ok {
		var err error
		snap.Status, err = status.SessionStatus(ctx)
		if err != nil {
			return acp.LocalSnapshot{}, err
		}
	}
	return snap, nil
}

func (h *connSessionHandle) Compact(ctx context.Context, keepLast int, instructions string) error {
	ext, ok := h.entry.session.(slashCommandSession)
	if !ok {
		return errors.New("compaction unavailable")
	}
	return h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		return ext.Compact(turnCtx, keepLast, instructions)
	})
}

func (h *connSessionHandle) sessionNameCommand(ctx context.Context, name string) (acp.SlashCommandResult, bool, error) {
	if err := ctx.Err(); err != nil {
		return acp.SlashCommandResult{}, true, err
	}
	if err := h.requireAttached(); err != nil {
		return acp.SlashCommandResult{}, true, err
	}
	path := h.entry.sessionDB + ".name"
	if name != "" {
		if err := os.WriteFile(path, []byte(name+"\n"), 0600); err != nil {
			return acp.SlashCommandResult{}, true, err
		}
		return acp.SlashCommandResult{Text: name}, true, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return acp.SlashCommandResult{}, true, nil
	}
	return acp.SlashCommandResult{Text: strings.TrimSpace(string(raw))}, true, err
}
