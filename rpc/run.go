// Package rpc adapts an SDK conversation to Pi-style stdio JSONL.
package rpc

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

type response struct {
	ID      *string `json:"id,omitempty"`
	Type    string  `json:"type"`
	Command string  `json:"command"`
	Success bool    `json:"success"`
	Data    any     `json:"data,omitempty"`
	Error   string  `json:"error,omitempty"`
}

type request struct {
	Autocomplete       *sdk.UIAutocompleteInput `json:"autocomplete"`
	ID                 *string                  `json:"id"`
	Type               string                   `json:"type"`
	Message            string                   `json:"message"`
	Images             []agent.Block            `json:"images"`
	StreamingBehavior  string                   `json:"streamingBehavior"`
	ModelID            string                   `json:"modelId"`
	Provider           string                   `json:"provider"`
	EntryID            *string                  `json:"entryId"`
	Since              *string                  `json:"since"`
	KeepLast           *int                     `json:"keepLast"`
	CustomInstructions string                   `json:"customInstructions"`
	Args               string                   `json:"args"`
	SessionPath        string                   `json:"sessionPath"`
	ParentSession      string                   `json:"parentSession"`
	InputPath          string                   `json:"inputPath"`
	OutputPath         string                   `json:"outputPath"`
	Level              string                   `json:"level"`
	Mode               string                   `json:"mode"`
	Name               string                   `json:"name"`
	Enabled            *bool                    `json:"enabled"`
	Models             []string                 `json:"models"`
	Command            string                   `json:"command"`
	UIScope            string                   `json:"scope"`
	UIAction           sdk.UIAction             `json:"action"`
	ExcludeFromContext bool                     `json:"excludeFromContext"`
}

type server struct {
	ctx    context.Context
	cancel context.CancelFunc
	convo  sdk.Conversation
	out    io.Writer

	mu                    sync.Mutex // serializes responses, events, and their protocol state
	closed                bool
	writeErr              error
	active                *operation
	hostMu                sync.Mutex
	workers               sync.WaitGroup
	commands              []sdk.Commands
	events                eventStream
	current               modelInfo
	uiPending             map[string]*sdk.UICall
	uiScopes              map[string]*uiScope
	uiCalls               map[*uiActionRun]struct{}
	autocompleteProviders []*sdk.UICall
	autocompleteRun       *uiActionRun
	bashRuns              map[*bashRun]struct{}
}

type operation struct {
	request       request
	cancel        context.CancelFunc
	ready         chan struct{}
	prompt        bool
	acked         bool
	deferredQueue []queuedInput
	endError      string
	aborted       bool
}

// Run reads commands and writes responses and conversation events until EOF or
// cancellation. EOF lets accepted commands settle. The caller owns in and out.
func Run(ctx context.Context, s sdk.Conversation, in io.Reader, out io.Writer, commands ...sdk.Commands) error {
	return RunWithUI(ctx, s, in, out, nil, commands...)
}

// RunWithUI also carries native extension interactions on the RPC stream.
func RunWithUI(ctx context.Context, s sdk.Conversation, in io.Reader, out io.Writer, ui *sdk.UI, commands ...sdk.Commands) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	rpc := &server{ctx: ctx, cancel: cancel, convo: s, out: out, commands: commands}
	if ui != nil {
		defer ui.Close()
		go rpc.forwardUI(ui, ui.Requests())
	}
	detach := s.Subscribe(rpc.onEvent)
	defer detach()
	defer func() {
		rpc.mu.Lock()
		rpc.closed = true
		rpc.mu.Unlock()
	}()

	lines := make(chan inputLine)
	go readLines(ctx, in, lines)
	for {
		select {
		case <-ctx.Done():
			return rpc.transportErr()
		case line, ok := <-lines:
			if !ok {
				if ui != nil {
					ui.Close()
					rpc.mu.Lock()
					rpc.cancelUIActions()
					rpc.mu.Unlock()
				}
				return rpc.drain()
			}
			if line.err != nil {
				return fmt.Errorf("read RPC commands: %w", line.err)
			}
			if !rpc.handleUIResponse(line.data) {
				rpc.handle(line.data)
			}
		}
	}
}

type inputLine struct {
	data []byte
	err  error
}

func readLines(ctx context.Context, in io.Reader, lines chan<- inputLine) {
	defer close(lines)
	reader := bufio.NewReader(in)
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) != 0 {
			select {
			case lines <- inputLine{data: line}:
			case <-ctx.Done():
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				select {
				case lines <- inputLine{err: err}:
				case <-ctx.Done():
				}
			}
			return
		}
	}
}

func (s *server) drain() error {
	done := make(chan struct{})
	go func() {
		s.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-s.ctx.Done():
	}
	return s.transportErr()
}

func (s *server) transportErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeErr != nil {
		return s.writeErr
	}
	return s.ctx.Err()
}

func (s *server) write(value any) {
	if s.closed || s.writeErr != nil || s.ctx.Err() != nil {
		return
	}
	if err := writeRecord(s.out, value); err != nil {
		s.writeErr = err
		s.cancel()
	}
}

func (s *server) reply(req request, data any, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeReply(req, data, err)
}

func (s *server) writeReply(req request, data any, err error) {
	res := response{ID: req.ID, Type: "response", Command: req.Type, Success: err == nil, Data: data}
	if err != nil {
		res.Data, res.Error = nil, err.Error()
	}
	s.write(res)
}

func (s *server) start(req request, prompt bool, run func(context.Context) (any, error)) {
	busy := s.convo.Busy()
	s.mu.Lock()
	if s.active != nil || busy {
		s.writeReply(req, nil, errors.New("conversation is busy"))
		s.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	op := &operation{request: req, cancel: cancel, ready: make(chan struct{}), prompt: prompt}
	s.active = op
	if prompt {
		s.events.runEnded = false
	}
	s.mu.Unlock()
	s.workers.Go(func() {
		defer cancel()
		data, err := run(ctx)
		s.mu.Lock()
		defer s.mu.Unlock()
		if !op.acked {
			if op.prompt && err == nil {
				s.acknowledge(op)
			} else {
				s.writeReply(req, data, err)
				close(op.ready)
			}
		}
		s.active = nil
		if op.prompt && op.acked {
			errorText := op.endError
			if errorText == "" && err != nil {
				errorText = err.Error()
			}
			s.events.writeAgentEnd(s.write, errorText, false)
			writeSettled(s.write, errorText, op.aborted || errors.Is(err, context.Canceled))
		}
	})
}

func (s *server) acknowledge(op *operation) {
	if op.acked {
		return
	}
	op.acked = true
	s.writeReply(op.request, object{"disposition": "started"}, nil)
	close(op.ready)
}

func (s *server) abort() {
	s.mu.Lock()
	s.cancelUIRequests()
	if op := s.active; op != nil {
		op.aborted = true
		// Before the engine has accepted the request, its Abort may have
		// nothing to cancel. Once active, durable execution needs its
		// original context to record the abort and run cleanup.
		if !op.prompt || !s.convo.Busy() || s.durableTools() == nil {
			op.cancel()
		}
	}
	s.mu.Unlock()
	s.convo.Abort()
}
