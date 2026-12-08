package codingtools

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"time"
)

type processResult struct {
	waitErr      error
	outputErr    error
	interrupted  error
	exitObserved bool
}

// Wait for both the shell and its output. A background child may still hold
// the write end after the shell exits, so cancellation remains armed until
// both have finished.
func runProcess(ctx context.Context, cmd *exec.Cmd, consume func(io.Reader) error) (processResult, error) {
	if err := ctx.Err(); err != nil {
		return processResult{}, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return processResult{}, err
	}
	defer func() { _ = reader.Close() }()
	cmd.Stdout = writer
	if cmd.Stderr == nil {
		cmd.Stderr = writer
	}
	setProcessGroup(cmd)
	err = cmd.Start()
	_ = writer.Close() // best-effort close of parent write end after child inherits fd
	if err != nil {
		return processResult{}, err
	}

	waited := make(chan error, 1)
	defer func() {
		if waited != nil {
			<-waited //nolint:errcheck // best-effort drain of exited child wait channel
		}
	}()
	go func(ch chan<- error) { ch <- cmd.Wait() }(waited)
	drained := make(chan error, 1)
	go func(ch chan<- error) {
		ch <- consume(reader)
	}(drained)

	result := processResult{}
	cancel := ctx.Done()
	stop := func() {
		killProcessGroup(cmd.Process)
		// A descendant that creates a new session can own the pipe too.
		// Bound how long it can hold up cancellation.
		_ = reader.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	}
	for waited != nil || drained != nil {
		select {
		case err := <-waited:
			result.waitErr = err
			result.exitObserved = result.interrupted == nil
			waited = nil
		case err := <-drained:
			result.outputErr = err
			drained = nil
			if err != nil && result.interrupted == nil {
				stop()
			}
		case <-cancel:
			result.interrupted = ctx.Err()
			cancel = nil
			select {
			case err := <-waited:
				result.waitErr = err
				result.exitObserved = true
				waited = nil
			default:
			}
			stop()
		}
	}
	return result, nil
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return processExitCode(exit)
	}
	return -1
}
