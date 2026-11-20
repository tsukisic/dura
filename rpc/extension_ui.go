package rpc

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tsukisic/gopi/sdk"
)

type uiScope struct {
	config    *sdk.UICall
	editorOff bool
}

func (s *server) forwardUI(ui *sdk.UI, requests <-chan *sdk.UICall) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ui.Done():
			return
		case call := <-requests:
			s.publishUI(call)
		}
	}
}

func (s *server) publishUI(call *sdk.UICall) {
	req := call.Request
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctx.Err() != nil {
		return
	}
	if call.Lifetime != nil && call.Lifetime.Err() != nil {
		return
	}
	if req.Scope != "" && tracksUIScope(req.Method) {
		if s.uiScopes == nil {
			s.uiScopes = make(map[string]*uiScope)
		}
		scope := s.uiScopes[req.Scope]
		if scope == nil {
			scope = &uiScope{}
			s.uiScopes[req.Scope] = scope
			if call.Lifetime != nil {
				go s.watchUIScope(call.Lifetime, req)
			}
		}
		if req.Method == sdk.UIConfigure {
			s.cancelUIEditor(req.Scope)
			s.setAutocompleteProvider(call)
			scope.config, scope.editorOff = call, false
		}
	}
	if req.Dialog() {
		if call.Context.Err() != nil {
			return
		}
		if s.uiPending == nil {
			s.uiPending = make(map[string]*sdk.UICall)
		}
		s.uiPending[req.ID] = call
		context.AfterFunc(call.Context, func() { s.expireUIDialog(call) })
	}
	s.write(req)
}

func (s *server) expireUIDialog(call *sdk.UICall) {
	req := call.Request
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uiPending[req.ID] == nil {
		return
	}
	if call.Lifetime != nil && call.Lifetime.Err() != nil {
		if _, watched := s.uiScopes[req.Scope]; !watched {
			s.resetUIScope(req)
		}
		return
	}
	delete(s.uiPending, req.ID)
	if req.Method == sdk.UIComponent {
		s.write(sdk.UIRequest{Type: sdk.UIRequestType, ID: req.ID, Method: sdk.UIDismiss, Scope: req.Scope})
	}
}

func (s *server) handleUIResponse(line []byte) bool {
	var envelope struct{ Type string }
	if json.Unmarshal(line, &envelope) != nil || envelope.Type != sdk.UIResponseType {
		return false
	}
	var response sdk.UIResponse
	if json.Unmarshal(line, &response) != nil || response.ID == "" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if call := s.uiPending[response.ID]; call != nil && call.Respond(response) {
		delete(s.uiPending, response.ID)
	}
	return true
}

// cancelUIRequests is called while holding the protocol lock.
func (s *server) cancelUIRequests() {
	s.cancelUIActions()
	for id, call := range s.uiPending {
		call.Respond(sdk.UIResponse{Cancelled: true})
		delete(s.uiPending, id)
		if call.Request.Method == sdk.UIComponent {
			s.write(sdk.UIRequest{Type: sdk.UIRequestType, ID: id, Method: sdk.UIDismiss, Scope: call.Request.Scope})
		}
	}
}

// cancelUIActions is called while holding the protocol lock.
func (s *server) cancelUIActions() {
	s.cancelAutocomplete()
	for action := range s.uiCalls {
		action.cancel()
	}
}

func tracksUIScope(method sdk.UIMethod) bool {
	switch method {
	case sdk.UIConfigure, sdk.UIFooter, sdk.UIEntry, sdk.UIStatus, sdk.UIWidget, sdk.UIComponent:
		return true
	default:
		return false
	}
}

func (s *server) watchUIScope(lifetime context.Context, req sdk.UIRequest) {
	select {
	case <-s.ctx.Done():
		return
	case <-lifetime.Done():
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.resetUIScope(req)
}

// resetUIScope is called while holding the protocol lock.
func (s *server) resetUIScope(req sdk.UIRequest) {
	s.cancelUIEditor(req.Scope)
	s.removeAutocompleteProvider(req.Scope)
	delete(s.uiScopes, req.Scope)
	for id, call := range s.uiPending {
		if call.Request.Scope == req.Scope {
			delete(s.uiPending, id)
		}
	}
	s.write(sdk.UIRequest{Type: sdk.UIRequestType, Method: sdk.UIReset, Scope: req.Scope, Source: req.Source})
}

type uiActionRun struct {
	cancel      context.CancelFunc
	editorScope string
}

func (s *server) cancelUIEditor(scope string) {
	for run := range s.uiCalls {
		if run.editorScope == scope {
			run.cancel()
		}
	}
}

func (s *server) runUIAction(req request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.UIAction.Kind == sdk.UIAutocompleteAction {
		s.writeReply(req, nil, errors.New("use extension_ui_autocomplete for autocomplete"))
		return
	}
	scope := s.uiScopes[req.UIScope]
	if scope == nil || scope.config == nil {
		s.writeReply(req, nil, errors.New("extension UI scope is unavailable"))
		return
	}
	editor := req.UIAction.Kind == "editor"
	if editor && scope.editorOff {
		s.writeReply(req, nil, errors.New("extension UI editor is restored"))
		return
	}
	if len(s.uiCalls) >= 16 {
		s.writeReply(req, nil, errors.New("too many pending extension UI actions"))
		return
	}
	if s.uiCalls == nil {
		s.uiCalls = make(map[*uiActionRun]struct{})
	}
	ctx, cancel := context.WithCancel(s.ctx)
	run := &uiActionRun{cancel: cancel}
	if editor {
		run.editorScope = req.UIScope
	}
	call := scope.config
	s.uiCalls[run] = struct{}{}
	s.workers.Go(func() {
		defer cancel()
		result, err := call.Invoke(ctx, req.UIAction)
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.uiCalls, run)
		if editor && err == nil {
			err = ctx.Err()
			if err == nil {
				err = call.Context.Err()
			}
			if err == nil && result.Restore {
				scope.editorOff = true
				s.cancelUIEditor(req.UIScope)
			}
		}
		s.writeReply(req, result, err)
	})
}
