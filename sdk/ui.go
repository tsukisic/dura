package sdk

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// UIMethod names a dialog or display update on an extension UI surface.
type UIMethod string

const (
	UIConfirm UIMethod = "confirm"
	UISelect  UIMethod = "select"
	UIInput   UIMethod = "input"
	UIEditor  UIMethod = "editor"
	UINotify  UIMethod = "notify"
	UIStatus  UIMethod = "setStatus"
	UIWidget  UIMethod = "setWidget"
)

const (
	UIRequestType  = "extension_ui_request"
	UIResponseType = "extension_ui_response"
)

// UIRequest contains the fields of one extension UI message. Timeout is in
// milliseconds. An omitted status text or widget lines clears that entry.
type UIRequest struct {
	Type            string             `json:"type,omitempty"`
	ID              string             `json:"id,omitempty"`
	Method          UIMethod           `json:"method"`
	Scope           string             `json:"scope,omitempty"`
	Config          *UIConfig          `json:"config,omitempty"`
	Presentation    *UIPresentation    `json:"presentation,omitempty"`
	Choices         []UIChoice         `json:"choices,omitempty"`
	Entry           *UITranscriptEntry `json:"entry,omitempty"`
	Source          string             `json:"source,omitempty"`
	Title           string             `json:"title,omitempty"`
	Message         string             `json:"message,omitempty"`
	Options         []string           `json:"options,omitempty"`
	Placeholder     string             `json:"placeholder,omitempty"`
	Prefill         string             `json:"prefill,omitempty"`
	Password        bool               `json:"password,omitempty"`
	Timeout         int64              `json:"timeout,omitempty"`
	NotifyType      string             `json:"notifyType,omitempty"`
	StatusKey       string             `json:"statusKey,omitempty"`
	StatusText      *string            `json:"statusText,omitempty"`
	WidgetKey       string             `json:"widgetKey,omitempty"`
	WidgetLines     []string           `json:"widgetLines,omitempty"`
	WidgetPlacement string             `json:"widgetPlacement,omitempty"`
}

// Dialog reports whether the request waits for a response.
func (r UIRequest) Dialog() bool {
	switch r.Method {
	case UIConfirm, UISelect, UIInput, UIEditor, UIComponent:
		return true
	default:
		return false
	}
}

// Validate checks the fields used by the selected UI method.
func (r UIRequest) Validate() error {
	switch r.Method {
	case UIConfirm, UIInput, UIEditor:
	case UISelect:
		if len(r.Options) == 0 {
			return errors.New("select requires at least one option")
		}
	case UIComponent:
		ids := make(map[string]bool)
		for _, choice := range r.Choices {
			if strings.TrimSpace(choice.ID) == "" || strings.TrimSpace(choice.Label) == "" || ids[choice.ID] {
				return errors.New("component choices require a unique ID and a label")
			}
			ids[choice.ID] = true
		}
		if len(ids) == 0 {
			return errors.New("component requires at least one choice")
		}
	case UIConfigure:
		if r.Scope == "" || r.Config == nil {
			return errors.New("UI configuration requires a scope and config")
		}
	case UIFooter:
	case UIEntry:
		if r.Entry == nil || strings.TrimSpace(r.Entry.CustomType) == "" {
			return errors.New("UI entry requires a custom type")
		}
	case UINotify:
	case UIStatus:
		if r.StatusKey == "" {
			return errors.New("status key is required")
		}
	case UIWidget:
		if r.WidgetKey == "" {
			return errors.New("widget key is required")
		}
		if r.WidgetPlacement != "" && r.WidgetPlacement != "aboveEditor" && r.WidgetPlacement != "belowEditor" {
			return fmt.Errorf("unknown widget placement %q", r.WidgetPlacement)
		}
	default:
		return fmt.Errorf("unknown UI method %q", r.Method)
	}
	if r.Timeout < 0 {
		return errors.New("UI timeout must be nonnegative")
	}
	return nil
}

// UIResponse represents cancellation, confirmation, or a text value. Pointers
// preserve explicit false confirmations and empty text.
type UIResponse struct {
	Type      string  `json:"type,omitempty"`
	ID        string  `json:"id,omitempty"`
	Cancelled bool    `json:"cancelled,omitempty"`
	Confirmed *bool   `json:"confirmed,omitempty"`
	Value     *string `json:"value,omitempty"`
}

func (r UIRequest) validResponse(result UIResponse) bool {
	switch {
	case result.Cancelled:
		return result.Value == nil && result.Confirmed == nil
	case r.Method == UIConfirm:
		return result.Confirmed != nil && result.Value == nil
	case result.Value == nil || result.Confirmed != nil:
		return false
	case r.Method == UIComponent:
		return slices.ContainsFunc(r.Choices, func(choice UIChoice) bool { return choice.ID == *result.Value })
	case r.Method == UISelect:
		return slices.Contains(r.Options, *result.Value)
	default:
		return r.Method == UIInput || r.Method == UIEditor
	}
}

// UI carries extension requests to one TUI or RPC frontend for its lifetime.
type UI struct {
	requests chan *UICall
	wake     chan struct{}
	done     chan struct{}
	active   atomic.Bool
	close    sync.Once
	mu       sync.Mutex
	queue    []*UICall
}

// NewUI creates a UI before extensions start. Display updates can queue until
// the frontend attaches. Dialogs require an attached frontend.
func NewUI() *UI {
	return &UI{requests: make(chan *UICall), wake: make(chan struct{}, 1), done: make(chan struct{})}
}

// Requests attaches the single frontend and returns its request stream.
func (u *UI) Requests() <-chan *UICall {
	if u.active.CompareAndSwap(false, true) {
		go u.deliver()
	}
	return u.requests
}

func (u *UI) deliver() {
	for {
		u.mu.Lock()
		if len(u.queue) == 0 {
			u.mu.Unlock()
			select {
			case <-u.done:
				return
			case <-u.wake:
				continue
			}
		}
		call := u.queue[0]
		u.queue[0] = nil
		u.queue = u.queue[1:]
		u.mu.Unlock()
		select {
		case <-u.done:
			return
		case u.requests <- call:
		}
	}
}

// Done closes when the frontend shuts down.
func (u *UI) Done() <-chan struct{} { return u.done }

// Close releases any callers waiting for a response.
func (u *UI) Close() {
	u.close.Do(func() {
		u.mu.Lock()
		defer u.mu.Unlock()
		close(u.done)
		u.queue = nil
	})
}

// UICall is an admitted request and its optional single response.
type UICall struct {
	Request             UIRequest
	Context             context.Context
	Lifetime            context.Context
	AutocompleteContext context.Context
	action              UIActionHandler
	done                <-chan struct{}
	replies             chan UIResponse
	replied             atomic.Bool
}

// Submit queues a request without blocking a protocol reader.
func (u *UI) Submit(ctx context.Context, request UIRequest) (*UICall, error) {
	return u.SubmitScoped(ctx, nil, request, nil)
}

// SubmitScoped associates updates with the lifetime of one extension instance.
// A configure request can also supply the owner of frontend action callbacks.
func (u *UI) SubmitScoped(ctx, lifetime context.Context, request UIRequest, action UIActionHandler) (*UICall, error) {
	return u.submitScoped(ctx, lifetime, nil, request, action, false)
}

// SubmitConfiguration publishes a UI configuration with a separately
// cancellable autocomplete lifetime. Initialize declarations reserve delivery.
func (u *UI) SubmitConfiguration(lifetime, autocomplete context.Context, request UIRequest, action UIActionHandler, initial bool) (*UICall, error) {
	return u.submitScoped(lifetime, lifetime, autocomplete, request, action, initial)
}

func (u *UI) submitScoped(ctx, lifetime, autocomplete context.Context, request UIRequest, action UIActionHandler, initial bool) (*UICall, error) {
	if err := request.Validate(); err != nil {
		return nil, err
	}
	if u == nil || (request.Dialog() && !u.active.Load()) {
		return nil, errors.New("extension UI is unavailable")
	}
	request.Type = UIRequestType
	if request.ID == "" {
		request.ID = rand.Text()
	}
	call := &UICall{Request: request, Context: ctx, Lifetime: lifetime, AutocompleteContext: autocomplete, action: action, done: u.done}
	if request.Dialog() {
		call.replies = make(chan UIResponse, 1)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	select {
	case <-u.done:
		return nil, errors.New("extension UI is closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	// Validated initialize declarations must survive a full display queue.
	if len(u.queue) >= 128 && !initial {
		return nil, errors.New("extension UI request queue is full")
	}
	u.queue = append(u.queue, call)
	select {
	case u.wake <- struct{}{}:
	default:
	}
	return call, nil
}

// Respond delivers a valid dialog result once. A false return leaves an
// invalid dialog response pending for another attempt.
func (c *UICall) Respond(result UIResponse) bool {
	if c.replies == nil || !c.Request.validResponse(result) || c.Context.Err() != nil {
		return false
	}
	select {
	case <-c.done:
		return false
	default:
	}
	if !c.replied.CompareAndSwap(false, true) {
		return false
	}
	c.replies <- result
	return true
}

// Wait returns the dialog result or cancellation when its context or frontend ends.
func (c *UICall) Wait() UIResponse {
	if c.replies == nil {
		return UIResponse{}
	}
	select {
	case result := <-c.replies:
		return result
	case <-c.Context.Done():
	case <-c.done:
	}
	return UIResponse{Cancelled: true}
}
