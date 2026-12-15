package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/tui"
)

// daemonConversation keeps the terminal's selection and subscriptions. The
// daemon owns execution, including when the terminal closes its socket.
type daemonConversation struct {
	rpc              *daemonRPC
	warning          string
	mu               sync.Mutex
	id, cwd          string
	selection        uint64
	selecting        string
	selectionUpdate  *acp.StateUpdateNotification
	selectionSettled bool
	commands         []acp.AvailableCommand
	config           []acp.SessionConfigOptionV2
	running          bool
	background       []acp.BackgroundItem
	promptDone       chan acp.LocalTurnFinished
	resuming         bool
	nextSub          uint64
	subscribers      map[uint64]func(agent.Event)
	eventQueue       chan sessionEvent
}

type sessionEvent struct {
	id    string
	event agent.Event
}

var (
	_ sdk.Conversation          = (*daemonConversation)(nil)
	_ sdk.MessageQueue          = (*daemonConversation)(nil)
	_ sdk.Resumer               = (*daemonConversation)(nil)
	_ sdk.Compactor             = (*daemonConversation)(nil)
	_ sdk.InstructedCompactor   = (*daemonConversation)(nil)
	_ sdk.SessionForker         = (*daemonConversation)(nil)
	_ sdk.Commands              = (*daemonConversation)(nil)
	_ sdk.SessionStatusProvider = (*daemonConversation)(nil)
	_ sdk.SelectionResumer      = (*daemonConversation)(nil)
	_ sdk.SavedSessionHost      = (*daemonConversation)(nil)
)

func newDaemonConversation(ctx context.Context, conn net.Conn, cwd, warning string, ui *tui.UI, stderr io.Writer) (*daemonConversation, error) {
	c := &daemonConversation{cwd: cwd, warning: warning, subscribers: make(map[uint64]func(agent.Event)), eventQueue: make(chan sessionEvent, 128)}
	c.rpc = newDaemonRPC(ctx, conn, ui, stderr, c.update)
	go c.dispatchEvents()
	var init acp.InitializeResultV2
	p := acp.InitializeParams{ProtocolVersion: acp.ProtocolVersionV2, Capabilities: json.RawMessage(`{"duraLocal":true,"detachOnDisconnect":true,"elicitation":{"form":{}}}`)}
	if err := c.rpc.call(ctx, "initialize", p, &init); err != nil {
		c.Close()
		return nil, err
	}
	if init.ProtocolVersion != acp.ProtocolVersionV2 || !init.DuraLocal {
		c.Close()
		return nil, errors.New("running durad does not support the terminal's ACP v2 capability")
	}
	return c, nil
}

func (c *daemonConversation) Close() { c.rpc.cancel() }

func (c *daemonConversation) session() (string, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.id, c.selection
}

func (c *daemonConversation) update(frame daemonFrame) {
	if frame.Method != "session/update" {
		return
	}
	var envelope struct {
		ID     string          `json:"sessionId"`
		Update json.RawMessage `json:"update"`
	}
	if json.Unmarshal(frame.Params, &envelope) != nil {
		return
	}
	var kind struct {
		SessionUpdate string `json:"sessionUpdate"`
	}
	if json.Unmarshal(envelope.Update, &kind) != nil {
		return
	}

	c.mu.Lock()
	if envelope.ID == c.selecting && envelope.ID != c.id {
		switch kind.SessionUpdate {
		case "state_update":
			var update acp.StateUpdateNotification
			if json.Unmarshal(envelope.Update, &update) == nil {
				c.selectionUpdate = &update
			}
		case "dura_attached_idle":
			c.selectionSettled = true
		}
		c.mu.Unlock()
		return
	}
	if envelope.ID != c.id {
		c.mu.Unlock()
		return
	}

	switch kind.SessionUpdate {
	case "state_update":
		var update acp.StateUpdateNotification
		if json.Unmarshal(envelope.Update, &update) == nil {
			c.background = update.Background
			if update.State != "idle" {
				c.running = true
			} else if update.StopReason != "" {
				c.running = false
			}
			c.mu.Unlock()
			c.enqueueEvent(envelope.ID, agent.Event{Type: "dura_background_update"})
			return
		}
	case "dura_turn_finished":
		var update acp.LocalTurnFinished
		if c.promptDone != nil && json.Unmarshal(envelope.Update, &update) == nil {
			select {
			case c.promptDone <- update:
			default:
			}
		}
	case "dura_attached_idle":
		c.running = false
		c.mu.Unlock()
		c.enqueueEvent(envelope.ID, agent.Event{Type: "dura_background_update"})
		return
	case "config_option_update":
		var update acp.ConfigOptionUpdateNotificationV2
		if json.Unmarshal(envelope.Update, &update) == nil {
			c.config = update.ConfigOptions
		}
	case "dura_event":
		var update acp.LocalEvent
		if json.Unmarshal(envelope.Update, &update) == nil {
			update.Event.ToolPreview = update.ToolPreview
			c.mu.Unlock()
			c.enqueueEvent(envelope.ID, update.Event)
			return
		}
	}
	c.mu.Unlock()
}

func (c *daemonConversation) enqueueEvent(id string, event agent.Event) {
	select {
	case c.eventQueue <- sessionEvent{id: id, event: event}:
	case <-c.rpc.ctx.Done():
	}
}

func (c *daemonConversation) dispatchEvents() {
	for {
		select {
		case <-c.rpc.ctx.Done():
			return
		case item := <-c.eventQueue:
			c.mu.Lock()
			var callbacks []func(agent.Event)
			if c.id == item.id {
				for _, fn := range c.subscribers {
					callbacks = append(callbacks, fn)
				}
			}
			c.mu.Unlock()
			for _, fn := range callbacks {
				fn(item.event)
			}
		}
	}
}

func (c *daemonConversation) Subscribe(fn func(agent.Event)) func() {
	c.mu.Lock()
	c.nextSub++
	id := c.nextSub
	c.subscribers[id] = fn
	c.mu.Unlock()
	return func() { c.mu.Lock(); delete(c.subscribers, id); c.mu.Unlock() }
}

func (c *daemonConversation) Busy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running || c.promptDone != nil || c.resuming
}

func (c *daemonConversation) Abort() {
	id, _ := c.session()
	go func() {
		ctx, cancel := c.rpc.controlContext()
		defer cancel()
		if err := c.rpc.call(ctx, "session/cancel", acp.SessionIDParams{SessionID: id}, nil); err != nil && c.rpc.ctx.Err() == nil {
			c.enqueueEvent(id, agent.Event{Type: agent.EventAgentEnd, Error: err.Error()})
		}
	}()
}

func promptToACP(id, delivery string, message agent.Message) (acp.PromptParams, error) {
	p := acp.PromptParams{SessionID: id, Delivery: delivery, Prompt: make([]acp.ContentBlock, 0, len(message.Content))}
	for _, block := range message.Content {
		if block.Type != "text" && block.Type != "image" {
			return acp.PromptParams{}, fmt.Errorf("unsupported user content type %q", block.Type)
		}
		p.Prompt = append(p.Prompt, acp.ContentBlock{Type: block.Type, Text: block.Text, Data: block.Data, MIMEType: block.MIMEType})
	}
	return p, nil
}

func (c *daemonConversation) PromptMessage(ctx context.Context, message agent.Message) error {
	c.mu.Lock()
	if c.running || c.promptDone != nil || c.resuming {
		c.mu.Unlock()
		return sdk.ErrBusy
	}
	id := c.id
	done := make(chan acp.LocalTurnFinished, 1)
	c.promptDone = done
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.promptDone = nil; c.mu.Unlock() }()
	p, err := promptToACP(id, "", message)
	if err != nil {
		return err
	}
	var accepted acp.PromptResultV2
	if err := c.rpc.call(ctx, "session/prompt", p, &accepted); err != nil {
		return err
	}
	for {
		select {
		case result := <-done:
			if result.MessageID == accepted.MessageID {
				return daemonStopResult(result.StopReason, result.Error)
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-c.rpc.ctx.Done():
			return io.ErrClosedPipe
		}
	}
}

func daemonStopResult(reason string, rpcErr *acp.RPCError) error {
	if rpcErr != nil {
		return rpcErr
	}
	switch reason {
	case "parked":
		return sdk.ErrSessionParked
	case "cancelled":
		return context.Canceled
	default:
		return nil
	}
}

func (c *daemonConversation) queue(message agent.Message, delivery string) error {
	id, _ := c.session()
	if !c.Busy() {
		return sdk.ErrIdle
	}
	p, err := promptToACP(id, delivery, message)
	if err != nil {
		return err
	}
	ctx, cancel := c.rpc.controlContext()
	defer cancel()
	if err := c.rpc.call(ctx, "session/prompt", p, nil); err != nil {
		var rpcErr *acp.RPCError
		if errors.As(err, &rpcErr) && rpcErr.Message == sdk.ErrIdle.Error() {
			return sdk.ErrIdle
		}
		return err
	}
	return nil
}

func (c *daemonConversation) Steer(text string) error {
	return c.SteerMessage(agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}
func (c *daemonConversation) FollowUp(text string) error {
	return c.FollowUpMessage(agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}
func (c *daemonConversation) SteerMessage(message agent.Message) error {
	return c.queue(message, "steer")
}
func (c *daemonConversation) FollowUpMessage(message agent.Message) error {
	return c.queue(message, "follow_up")
}

func (c *daemonConversation) snapshot(ctx context.Context, id string, history bool) (acp.LocalSnapshot, error) {
	var snap acp.LocalSnapshot
	if id == "" {
		return snap, errors.New("no durad session selected")
	}
	err := c.rpc.call(ctx, "dura/snapshot", acp.LocalSessionParams{SessionID: id, History: history}, &snap)
	return snap, err
}

func (c *daemonConversation) readHistory() acp.LocalSnapshot {
	id, _ := c.session()
	ctx, cancel := c.rpc.controlContext()
	defer cancel()
	snap, err := c.snapshot(ctx, id, true)
	if err != nil && c.rpc.ctx.Err() == nil {
		_, _ = fmt.Fprintf(c.rpc.stderr, "read durad transcript: %v\n", err)
	}
	return snap
}

func (c *daemonConversation) Messages() []agent.Message   { return c.readHistory().Messages }
func (c *daemonConversation) Entries() []transcript.Entry { return c.readHistory().Entries }
func (c *daemonConversation) Head() string                { return c.readHistory().Head }

func (c *daemonConversation) Fork(ctx context.Context, entryID string) error {
	if entryID == "" {
		return errors.New("entryId is required")
	}
	_, err := c.Run(ctx, "rewind", entryID)
	return err
}

func (c *daemonConversation) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	id, selection := c.session()
	snap, err := c.snapshot(ctx, id, false)
	if err != nil {
		return sdk.SessionStatus{}, err
	}
	if _, current := c.session(); current != selection {
		return sdk.SessionStatus{}, sdk.ErrSelectionChanged
	}
	snap.Status.SelectionID = selection
	return snap.Status, nil
}

func (c *daemonConversation) Resume(ctx context.Context) error {
	_, selection := c.session()
	return c.ResumeSelection(ctx, selection)
}

func (c *daemonConversation) ResumeSelection(ctx context.Context, selection uint64) error {
	c.mu.Lock()
	if selection != c.selection {
		c.mu.Unlock()
		return sdk.ErrSelectionChanged
	}
	if c.running || c.promptDone != nil || c.resuming {
		c.mu.Unlock()
		return sdk.ErrBusy
	}
	id := c.id
	c.resuming = true
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.resuming = false; c.mu.Unlock() }()
	var result acp.PromptResult
	if err := c.rpc.call(ctx, "session/resume_turn", acp.SessionIDParams{SessionID: id}, &result); err != nil {
		return err
	}
	return daemonStopResult(result.StopReason, nil)
}

func (c *daemonConversation) Compact(ctx context.Context, keepLast int) error {
	return c.CompactWithInstructions(ctx, keepLast, "")
}

func (c *daemonConversation) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	id, _ := c.session()
	return c.rpc.call(ctx, "dura/compact", acp.LocalSessionParams{SessionID: id, KeepLast: keepLast, Instructions: instructions}, nil)
}

func (c *daemonConversation) Names() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	names := []string{"new", "clone", "effort", "name", "diff"}
	for _, command := range c.commands {
		names = append(names, command.Name)
	}
	return names
}

func (c *daemonConversation) Run(ctx context.Context, name, args string) (string, error) {
	switch name {
	case "new":
		return c.newSession(ctx, acp.NewSessionParams{CWD: c.WorkingDirectory()})
	case "clone":
		return c.fork(ctx, "", false)
	case "diff":
		id, _ := c.session()
		snap, err := c.snapshot(ctx, id, true)
		if err != nil {
			return "", err
		}
		return transcriptDiff(snap.Entries, snap.Head, args)
	case "effort":
		if args == "" {
			return c.CurrentModel().Selector(), nil
		}
		return "", c.setConfig(ctx, "thought_level", args)
	}
	id, _ := c.session()
	var result string
	line := strings.TrimSpace("/" + name + " " + args)
	err := c.rpc.call(ctx, "dura/command", acp.LocalSessionParams{SessionID: id, Command: line}, &result)
	return result, err
}

func (c *daemonConversation) WorkingDirectory() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cwd
}

func (c *daemonConversation) LoadAttachment(path string) (agent.Block, error) {
	return loadAttachment(c.WorkingDirectory(), path)
}

func (c *daemonConversation) StatusBadge() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	badge := c.warning
	count := 0
	for _, item := range c.background {
		if item.Type == "process" && item.Status == "running" {
			count++
		}
	}
	if count > 0 {
		if badge != "" {
			badge += " · "
		}
		badge += fmt.Sprintf("Background %d", count)
	}
	return badge
}

func (c *daemonConversation) Background() []acp.BackgroundItem {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.background)
}
