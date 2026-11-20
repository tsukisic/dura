package rpc

import (
	"context"
	"slices"

	"github.com/tsukisic/gopi/internal/autocomplete"
	"github.com/tsukisic/gopi/sdk"
)

// Autocomplete state and result publication are serialized by the protocol lock.
func (s *server) cancelAutocomplete() {
	if s.autocompleteRun != nil {
		s.autocompleteRun.cancel()
		s.autocompleteRun = nil
	}
}

func (s *server) setAutocompleteProvider(call *sdk.UICall) {
	scope := call.Request.Scope
	if !call.HasAutocomplete() {
		s.removeAutocompleteProvider(scope)
		return
	}
	s.cancelAutocomplete()
	i := slices.IndexFunc(s.autocompleteProviders, func(previous *sdk.UICall) bool { return previous.Request.Scope == scope })
	watch := i < 0 || s.autocompleteProviders[i].AutocompleteContext != call.AutocompleteContext
	if i < 0 {
		s.autocompleteProviders = append(s.autocompleteProviders, call)
	} else {
		s.autocompleteProviders[i] = call
	}

	if watch && call.AutocompleteContext != nil {
		go s.watchAutocompleteProvider(call)
	}
}

func (s *server) removeAutocompleteProvider(scope string) bool {
	i := slices.IndexFunc(s.autocompleteProviders, func(call *sdk.UICall) bool { return call.Request.Scope == scope })
	if i < 0 {
		return false
	}
	s.autocompleteProviders = slices.Delete(s.autocompleteProviders, i, i+1)
	s.cancelAutocomplete()
	return true
}

func (s *server) watchAutocompleteProvider(call *sdk.UICall) {
	select {
	case <-s.ctx.Done():
		return
	case <-call.AutocompleteContext.Done():
	}
	req := call.Request
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retireAutocompleteProvider(req)
}

func (s *server) retireAutocompleteProvider(req sdk.UIRequest) {
	if s.removeAutocompleteProvider(req.Scope) {
		s.write(sdk.UIRequest{Type: sdk.UIRequestType, Method: sdk.UIResetAutocomplete, Scope: req.Scope, Source: req.Source})
	}
}

func (s *server) runAutocomplete(req request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelAutocomplete()
	if req.Autocomplete == nil {
		s.writeReply(req, sdk.UIAutocompleteResult{Cancelled: true}, nil)
		return
	}
	input := *req.Autocomplete
	if err := input.Validate(); err != nil {
		s.writeReply(req, nil, err)
		return
	}
	providers := slices.Clone(s.autocompleteProviders)
	for _, call := range providers {
		if !call.HasAutocomplete() {
			s.retireAutocompleteProvider(call.Request)
		}
	}
	providers = slices.Clone(s.autocompleteProviders)
	ctx, cancel := context.WithCancel(s.ctx)
	run := &uiActionRun{cancel: cancel}
	s.autocompleteRun = run
	s.workers.Go(func() {
		defer cancel()
		var items []sdk.UIAutocompleteItem
		err := ctx.Err()
		if err == nil {
			base := autocomplete.Builtin(input, s.convo, s.commands)
			items, err = sdk.CompleteAutocomplete(ctx, input, base, providers)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.autocompleteRun != run {
			s.writeReply(req, sdk.UIAutocompleteResult{Cancelled: true}, nil)
			return
		}
		s.autocompleteRun = nil
		if err != nil {
			s.writeReply(req, sdk.UIAutocompleteResult{Cancelled: true}, nil)
			return
		}
		var scopes []string
		for _, call := range providers {
			if !call.HasAutocomplete() {
				s.writeReply(req, sdk.UIAutocompleteResult{Cancelled: true}, nil)
				return
			}
			scopes = append(scopes, call.Request.Scope)
		}
		s.writeReply(req, sdk.UIAutocompleteResult{Suggestions: items, Scopes: scopes}, nil)
	})
}
