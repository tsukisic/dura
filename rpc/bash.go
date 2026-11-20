package rpc

import (
	"context"
	"errors"
	"strings"

	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/session"
)

type bashRun struct{ cancel context.CancelFunc }

type bashRecorder interface {
	RecordBash(context.Context, session.BashRecord) error
}

type workspaceBashRecorder interface {
	Path() string
	RecordBashFor(context.Context, string, session.BashRecord) error
}

func (s *server) bash(req request) {
	if strings.TrimSpace(req.Command) == "" {
		s.reply(req, nil, errors.New("command is required"))
		return
	}
	var record func(context.Context, session.BashRecord) error
	if workspace := capability[workspaceBashRecorder](s); workspace != nil {
		path := workspace.Path()
		record = func(ctx context.Context, result session.BashRecord) error {
			return workspace.RecordBashFor(ctx, path, result)
		}
	} else if backend := capability[bashRecorder](s); backend != nil {
		record = backend.RecordBash
	} else {
		s.unavailable(req)
		return
	}
	var cwd string
	if host := capability[interface{ WorkingDirectory() string }](s); host != nil {
		cwd = host.WorkingDirectory()
	}
	ctx, cancel := context.WithCancel(s.ctx)
	run := &bashRun{cancel: cancel}
	s.mu.Lock()
	if s.bashRuns == nil {
		s.bashRuns = make(map[*bashRun]struct{})
	}
	s.bashRuns[run] = struct{}{}
	s.mu.Unlock()

	s.workers.Go(func() {
		shell, err := codingtools.RunBash(ctx, cwd, req.Command, func(delta string) {
			s.mu.Lock()
			defer s.mu.Unlock()
			event := object{"type": "bash_execution_update", "delta": delta}
			if req.ID != nil {
				event["id"] = *req.ID
			}
			s.write(event)
		})
		result := session.BashResult(shell)
		s.mu.Lock()
		delete(s.bashRuns, run)
		s.mu.Unlock()
		cancel()
		if err == nil {
			err = record(s.ctx, session.BashRecord{BashResult: result, Command: req.Command, ExcludeFromContext: req.ExcludeFromContext})
		}
		s.reply(req, result, err)
	})
}

func (s *server) abortBash() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for run := range s.bashRuns {
		run.cancel()
	}
}
