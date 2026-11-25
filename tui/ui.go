package tui

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
)

type UIMethod string

const (
	UISelect UIMethod = "select"
	UIInput  UIMethod = "input"
)

// UIRequest describes a local terminal dialog.
type UIRequest struct {
	ID       string
	Method   UIMethod
	Title    string
	Options  []string
	Password bool
}

type UIResponse struct {
	Cancelled bool
	Value     *string
}

// UI carries local dialogs to the attached frontend.
type UI struct {
	requests chan *UICall
	done     chan struct{}
	active   atomic.Bool
	close    sync.Once
}

func NewUI() *UI {
	return &UI{requests: make(chan *UICall), done: make(chan struct{})}
}

func (u *UI) Requests() <-chan *UICall {
	u.active.Store(true)
	return u.requests
}

func (u *UI) Done() <-chan struct{} { return u.done }

func (u *UI) Close() {
	u.close.Do(func() { close(u.done) })
}

type UICall struct {
	Request UIRequest
	Context context.Context
	done    <-chan struct{}
	replies chan UIResponse
	replied atomic.Bool
}

func (u *UI) Submit(ctx context.Context, request UIRequest) (*UICall, error) {
	if u == nil || !u.active.Load() {
		return nil, errors.New("terminal UI is unavailable")
	}
	switch request.Method {
	case UISelect:
		if len(request.Options) == 0 {
			return nil, errors.New("select requires at least one option")
		}
		request.Options = slices.Clone(request.Options)
	case UIInput:
	default:
		return nil, errors.New("unknown terminal dialog method")
	}
	if request.ID == "" {
		request.ID = rand.Text()
	}
	call := &UICall{Request: request, Context: ctx, done: u.done, replies: make(chan UIResponse, 1)}
	select {
	case <-u.done:
		return nil, errors.New("terminal UI is closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	case u.requests <- call:
		return call, nil
	}
}

func (c *UICall) Respond(result UIResponse) bool {
	if result.Cancelled == (result.Value != nil) || c.Context.Err() != nil {
		return false
	}
	if !result.Cancelled && c.Request.Method == UISelect && !slices.Contains(c.Request.Options, *result.Value) {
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

func (c *UICall) Wait() UIResponse {
	select {
	case result := <-c.replies:
		return result
	case <-c.Context.Done():
	case <-c.done:
	}
	return UIResponse{Cancelled: true}
}
