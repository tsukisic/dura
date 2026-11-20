package extensions

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/tsukisic/gopi/sdk"
)

type uiParams struct {
	sdk.UIRequest
	RequestID uint64 `json:"requestId,omitempty"`
}

// handleUI admits the frontend request in wire order. Only waiting for a
// dialog reply runs asynchronously, leaving the reader free to route replies.
func (p *process) handleUI(message wireMessage) {
	var params uiParams
	if err := json.Unmarshal(message.Params, &params); err != nil {
		p.respondUI(message.ID, sdk.UIResponse{}, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	req := params.UIRequest
	if req.Method == sdk.UIReset || req.Method == sdk.UIDismiss || req.Method == sdk.UIResetAutocomplete {
		p.respondUI(message.ID, sdk.UIResponse{}, &rpcError{Code: -32602, Message: "host-managed UI method"})
		return
	}
	switch req.Method {
	case "status":
		req.Method = sdk.UIStatus
	case "widget":
		req.Method = sdk.UIWidget
	}
	req.Type, req.ID, req.Source, req.Scope = "", "", p.path, p.uiScope
	if err := req.Validate(); err != nil {
		p.respondUI(message.ID, sdk.UIResponse{}, &rpcError{Code: -32602, Message: err.Error()})
		return
	}
	if req.Method == sdk.UIConfigure {
		if err := req.Config.Validate(); err != nil {
			p.respondUI(message.ID, sdk.UIResponse{}, &rpcError{Code: -32602, Message: err.Error()})
			return
		}
	} else {
		req.Config = nil
	}
	if req.Dialog() && message.ID == 0 {
		return
	}

	parent := p.uiCtx
	if params.RequestID != 0 {
		p.mu.Lock()
		call, ok := p.pending[params.RequestID]
		p.mu.Unlock()
		if !ok {
			p.respondUI(message.ID, sdk.UIResponse{Cancelled: true}, nil)
			return
		}
		parent = call.ctx
	}
	if p.uiCtx.Err() != nil {
		p.respondUI(message.ID, sdk.UIResponse{Cancelled: true}, nil)
		return
	}
	if !req.Dialog() {
		_, err := p.submitDisplay(parent, req)
		p.respondUI(message.ID, sdk.UIResponse{Cancelled: err != nil}, nil)
		return
	}

	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(p.uiCtx, cancel)
	var timer *time.Timer
	if req.Timeout > 0 {
		limit := int64(math.MaxInt64) / int64(time.Millisecond)
		timer = time.AfterFunc(time.Duration(min(req.Timeout, limit))*time.Millisecond, cancel)
	}
	cleanup := func() {
		stop()
		if timer != nil {
			timer.Stop()
		}
		cancel()
	}
	p.uiMu.Lock()
	active := p.uiActive
	p.uiMu.Unlock()
	if !active {
		cleanup()
		p.respondUI(message.ID, sdk.UIResponse{Cancelled: true}, nil)
		return
	}
	call, err := p.ui.SubmitScoped(ctx, p.uiCtx, req, nil)
	if err != nil {
		cleanup()
		p.respondUI(message.ID, sdk.UIResponse{Cancelled: true}, nil)
		return
	}
	go func() {
		defer cleanup()
		p.respondUI(message.ID, call.Wait(), nil)
	}()
}

func (p *process) respondUI(id uint64, result sdk.UIResponse, rpcErr *rpcError) {
	result.Type, result.ID = "", ""
	p.respond(id, result, rpcErr)
}

// PublishUI makes the initialized surfaces and queued display updates visible.
func (h *Host) PublishUI() {
	for _, p := range h.processes {
		p.publishUI()
	}
}

// RetireUI removes the generation's frontend surfaces and cancels its dialogs.
func (h *Host) RetireUI() {
	for _, p := range h.processes {
		p.stopUI()
	}
}

// RetireAutocomplete stops completions at catalog replacement, even when
// the old generation still owns a running tool or dialog.
func (h *Host) RetireAutocomplete() {
	for _, p := range h.processes {
		p.stopAutocomplete()
	}
}

func (p *process) publishUI() {
	p.uiMu.Lock()
	defer p.uiMu.Unlock()
	if p.uiActive || p.ui == nil || p.uiCtx.Err() != nil {
		return
	}
	p.uiActive = true
	if !p.uiConfig.Empty() {
		req := sdk.UIRequest{Method: sdk.UIConfigure, Source: p.path, Scope: p.uiScope, Config: p.uiConfig}
		_, _ = p.submitUIConfig(req, true)
	}
	for _, req := range p.uiStaged {
		if req.Method == sdk.UIConfigure {
			// The bounded staging queue already admitted this configuration.
			_, _ = p.submitUIConfig(req, true)
		} else {
			_, _ = p.submitActiveDisplay(p.uiCtx, req)
		}
	}
	p.uiStaged = nil
}

func (p *process) submitDisplay(ctx context.Context, req sdk.UIRequest) (*sdk.UICall, error) {
	p.uiMu.Lock()
	defer p.uiMu.Unlock()
	if p.ui == nil || p.uiCtx.Err() != nil || ctx.Err() != nil {
		return nil, errors.New("extension UI is unavailable")
	}
	if !p.uiActive {
		if len(p.uiStaged) == 128 {
			return nil, errors.New("extension UI staging queue is full")
		}
		p.uiStaged = append(p.uiStaged, req)
		return nil, nil
	}
	return p.submitActiveDisplay(ctx, req)
}

// submitActiveDisplay and submitUIConfig run with uiMu held.
func (p *process) submitActiveDisplay(ctx context.Context, req sdk.UIRequest) (*sdk.UICall, error) {
	if req.Method == sdk.UIConfigure {
		return p.submitUIConfig(req, false)
	}
	return p.ui.SubmitScoped(ctx, p.uiCtx, req, nil)
}

func (p *process) submitUIConfig(req sdk.UIRequest, initial bool) (*sdk.UICall, error) {
	editorCtx, cancelEditor := context.WithCancel(p.uiCtx)
	handler := func(ctx context.Context, action sdk.UIAction) (sdk.UIActionResult, error) {
		if action.Kind != "editor" {
			return p.runUIAction(ctx, action)
		}
		if err := editorCtx.Err(); err != nil {
			return sdk.UIActionResult{}, err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(editorCtx, cancel)
		defer stop()
		result, err := p.runUIAction(ctx, action)
		if err == nil {
			err = editorCtx.Err()
		}
		return result, err
	}
	call, err := p.ui.SubmitConfiguration(p.uiCtx, p.autocompleteCtx, req, handler, initial)
	if err != nil {
		cancelEditor()
		return nil, err
	}
	if p.uiEditorCancel != nil {
		p.uiEditorCancel()
	}
	p.uiEditorCancel = cancelEditor
	return call, nil
}

func (p *process) runUIAction(ctx context.Context, action sdk.UIAction) (sdk.UIActionResult, error) {
	var result sdk.UIActionResult
	err := p.call(ctx, "ui/action", action, &result, nil)
	return result, err
}
