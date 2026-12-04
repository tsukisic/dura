package mcpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	defaultStderrTailBytes = 8 << 10
	stdioCloseGrace        = 500 * time.Millisecond
	stdioWriteQueueCap     = 32
)

var errLineTooLong = errors.New("mcpclient: stdio response exceeded size limit")

type stdioResult struct {
	env rpcEnvelope
	err error
}

type stdioWriteReq struct {
	data []byte
	done chan error
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func newTailBuffer(max int) *tailBuffer {
	return &tailBuffer{max: max}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.max <= 0 {
		return len(p), nil
	}
	if len(p) >= b.max {
		b.buf = append(b.buf[:0], p[len(p)-b.max:]...)
		return len(p), nil
	}
	if len(b.buf)+len(p) > b.max {
		drop := len(b.buf) + len(p) - b.max
		copy(b.buf, b.buf[drop:])
		b.buf = b.buf[:len(b.buf)-drop]
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(string(b.buf))
}

type stdioTransport struct {
	cfg             Config
	envSecrets      []string
	setResponseMode func(string)

	mu         sync.Mutex
	started    bool
	closed     bool
	dead       bool
	deadErr    error
	pending    map[int64]chan stdioResult
	cmd        *exec.Cmd
	pid        int
	stdin      *os.File
	stdout     *os.File
	stderr     *os.File
	writeCh    chan stdioWriteReq
	closedCh   chan struct{}
	deadCh     chan struct{}
	stderrTail *tailBuffer
	writerDone chan struct{}
	stdoutDone chan struct{}
	stderrDone chan struct{}
	procDone   chan struct{}
	waitDone   chan struct{}
	waitErr    error

	stdinCloseOnce  sync.Once
	stdoutCloseOnce sync.Once
	stderrCloseOnce sync.Once
	closeOnce       sync.Once
	closeErr        error
}

func newStdioTransport(cfg Config, setResponseMode func(string)) *stdioTransport {
	var envSecrets []string
	for k, v := range cfg.Env {
		if v != "" && isSensitiveKey(k) {
			envSecrets = append(envSecrets, v)
		}
	}
	return &stdioTransport{
		cfg:             cfg,
		envSecrets:      envSecrets,
		setResponseMode: setResponseMode,
		pending:         make(map[int64]chan stdioResult),
		closedCh:        make(chan struct{}),
		deadCh:          make(chan struct{}),
		stderrTail:      newTailBuffer(defaultStderrTailBytes),
	}
}

func (t *stdioTransport) closePipeOnce(once *sync.Once, fp **os.File) {
	once.Do(func() {
		t.mu.Lock()
		f := *fp
		t.mu.Unlock()
		if f != nil {
			_ = f.Close()
		}
	})
}

func (t *stdioTransport) closeStdin()  { t.closePipeOnce(&t.stdinCloseOnce, &t.stdin) }
func (t *stdioTransport) closeStdout() { t.closePipeOnce(&t.stdoutCloseOnce, &t.stdout) }
func (t *stdioTransport) closeStderr() { t.closePipeOnce(&t.stderrCloseOnce, &t.stderr) }

func (t *stdioTransport) currentDeadErr() error {
	t.mu.Lock()
	err := t.deadErr
	t.mu.Unlock()
	if err != nil {
		return err
	}
	return errors.New("mcpclient: stdio server exited")
}

func (t *stdioTransport) processPID() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.pid
}

func (t *stdioTransport) ensureStarted() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errors.New("mcpclient: stdio client is closed")
	}
	if t.dead {
		if t.deadErr != nil {
			return t.deadErr
		}
		return errors.New("mcpclient: stdio server exited")
	}
	if t.started {
		return nil
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("mcpclient: stdio stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return fmt.Errorf("mcpclient: stdio stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return fmt.Errorf("mcpclient: stdio stderr pipe: %w", err)
	}

	cmd := exec.Command(t.cfg.Command, t.cfg.Args...)
	if strings.TrimSpace(t.cfg.CWD) != "" {
		cmd.Dir = t.cfg.CWD
	}
	cmd.Env = safeSubprocessEnv(t.cfg.Env)
	configureProcessGroup(cmd)
	cmd.Stdin = stdinR
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW

	if err := cmd.Start(); err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return fmt.Errorf("mcpclient: start stdio server %q: %w", t.cfg.Command, err)
	}

	// Close child-side pipe ends in parent so EOF propagates cleanly.
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()

	t.cmd = cmd
	if cmd.Process != nil {
		t.pid = cmd.Process.Pid
	}
	t.stdin = stdinW
	t.stdout = stdoutR
	t.stderr = stderrR
	t.writeCh = make(chan stdioWriteReq, stdioWriteQueueCap)
	t.writerDone = make(chan struct{})
	t.stdoutDone = make(chan struct{})
	t.stderrDone = make(chan struct{})
	t.procDone = make(chan struct{})
	t.waitDone = make(chan struct{})
	t.started = true

	// Single writer goroutine serializing stdin frames without holding a mutex across blocking writes.
	go t.writeLoop(stdinW)

	// Single stderr reader goroutine feeding bounded tail buffer.
	go func() {
		defer close(t.stderrDone)
		defer t.closeStderr()
		_, _ = io.Copy(t.stderrTail, stderrR)
	}()

	// Single reaper goroutine: guarantees cmd.Wait() is called exactly once and
	// never hangs even if a descendant inherited pipes (close() shuts local pipe ends).
	go func() {
		err := cmd.Wait()
		t.mu.Lock()
		t.waitErr = err
		t.mu.Unlock()
		close(t.procDone)
		<-t.stdoutDone
		<-t.stderrDone
		close(t.waitDone)
	}()

	// Single stdout reader goroutine routing JSON-RPC frames by id.
	go t.readLoop(stdoutR)

	return nil
}

func (t *stdioTransport) writeLoop(stdin *os.File) {
	defer close(t.writerDone)
	defer t.closeStdin()
	for {
		select {
		case <-t.closedCh:
			return
		case <-t.deadCh:
			return
		case req := <-t.writeCh:
			_, err := stdin.Write(req.data)
			if err != nil {
				tail := redactString(t.stderrTail.String(), t.envSecrets...)
				if tail != "" {
					err = fmt.Errorf("mcpclient: write stdio request: %w: %s", err, tail)
				} else {
					err = fmt.Errorf("mcpclient: write stdio request: %w", err)
				}
			}
			req.done <- err
		}
	}
}

func (t *stdioTransport) readLoop(stdout io.Reader) {
	defer t.closeStdout()
	reader := bufio.NewReaderSize(stdout, 64*1024)
	var streamErr error
	for {
		line, err := readLineBounded(reader, t.cfg.MaxResponseBytes)
		if errors.Is(err, errLineTooLong) {
			t.failAllPending(errLineTooLong)
			continue
		}
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var in incomingEnvelope
				if jsonErr := json.Unmarshal(trimmed, &in); jsonErr == nil {
					if env, ok := in.toRPCEnvelope(); ok && env.ID != nil {
						if t.setResponseMode != nil {
							t.setResponseMode("stdio")
						}
						t.deliver(*env.ID, stdioResult{env: env})
					}
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				streamErr = err
			}
			break
		}
	}

	// Signal stdout EOF so reaper can finalize once stderr also closes.
	close(t.stdoutDone)

	// Briefly wait for process reap + stderr capture so pending waiters see exit reason + stderr tail.
	waitTimer := time.NewTimer(250 * time.Millisecond)
	select {
	case <-t.procDone:
		select {
		case <-t.stderrDone:
		case <-waitTimer.C:
		}
		waitTimer.Stop()
	case <-waitTimer.C:
	}

	t.mu.Lock()
	waitErr := t.waitErr
	closed := t.closed
	t.mu.Unlock()

	var exitErr error
	if closed {
		exitErr = errors.New("mcpclient: stdio client closed")
	} else {
		exitErr = t.formatExitError(streamErr, waitErr)
	}
	t.markDead(exitErr)
}

func (t *stdioTransport) formatExitError(streamErr, waitErr error) error {
	tail := redactString(t.stderrTail.String(), t.envSecrets...)
	var msg string
	switch {
	case streamErr != nil && waitErr != nil:
		msg = fmt.Sprintf("mcpclient: stdio server failed (%v; exit: %v)", streamErr, waitErr)
	case streamErr != nil:
		msg = fmt.Sprintf("mcpclient: stdio read error: %v", streamErr)
	case waitErr != nil:
		msg = fmt.Sprintf("mcpclient: stdio server exited: %v", waitErr)
	default:
		msg = "mcpclient: stdio server closed stdout (EOF)"
	}
	if tail != "" {
		msg += ": " + tail
	}
	return errors.New(msg)
}

func (t *stdioTransport) deliver(id int64, res stdioResult) {
	t.mu.Lock()
	ch, ok := t.pending[id]
	if ok {
		delete(t.pending, id)
	}
	t.mu.Unlock()
	if ok {
		ch <- res
	}
}

func (t *stdioTransport) drainPendingLocked() []chan stdioResult {
	waiters := make([]chan stdioResult, 0, len(t.pending))
	for id, ch := range t.pending {
		waiters = append(waiters, ch)
		delete(t.pending, id)
	}
	return waiters
}

func notifyStdioWaiters(waiters []chan stdioResult, err error) {
	for _, ch := range waiters {
		ch <- stdioResult{err: err}
	}
}

func (t *stdioTransport) failAllPending(err error) {
	t.mu.Lock()
	waiters := t.drainPendingLocked()
	t.mu.Unlock()
	notifyStdioWaiters(waiters, err)
}

func (t *stdioTransport) markDead(err error) {
	t.mu.Lock()
	if !t.dead {
		t.dead = true
		t.deadErr = err
		close(t.deadCh)
	}
	waiters := t.drainPendingLocked()
	t.mu.Unlock()
	t.closeStdin()
	notifyStdioWaiters(waiters, err)
}

func (t *stdioTransport) writeFrame(ctx context.Context, body []byte) error {
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, body); err != nil {
		return fmt.Errorf("mcpclient: compact JSON-RPC frame: %w", err)
	}
	compacted.WriteByte('\n')

	t.mu.Lock()
	closed, dead, deadErr := t.closed, t.dead, t.deadErr
	writeCh, closedCh, deadCh := t.writeCh, t.closedCh, t.deadCh
	t.mu.Unlock()
	if closed {
		return errors.New("mcpclient: stdio client is closed")
	}
	if dead {
		if deadErr != nil {
			return deadErr
		}
		return errors.New("mcpclient: stdio server exited")
	}
	if writeCh == nil {
		return errors.New("mcpclient: stdio stdin is unavailable")
	}

	req := stdioWriteReq{
		data: compacted.Bytes(),
		done: make(chan error, 1),
	}
	select {
	case writeCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-closedCh:
		return errors.New("mcpclient: stdio client is closed")
	case <-deadCh:
		return t.currentDeadErr()
	}

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-closedCh:
		return errors.New("mcpclient: stdio client is closed")
	case <-deadCh:
		return t.currentDeadErr()
	}
}

func (t *stdioTransport) do(ctx context.Context, body []byte, _ bool) (rpcEnvelope, http.Header, error) {
	if err := ctx.Err(); err != nil {
		return rpcEnvelope{}, nil, err
	}
	id, err := extractRequestID(body)
	if err != nil {
		return rpcEnvelope{}, nil, err
	}
	if err := t.ensureStarted(); err != nil {
		return rpcEnvelope{}, nil, redactSecrets(err, t.envSecrets...)
	}

	ch := make(chan stdioResult, 1)
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return rpcEnvelope{}, nil, errors.New("mcpclient: stdio client is closed")
	}
	if t.dead {
		err := t.deadErr
		t.mu.Unlock()
		if err == nil {
			err = errors.New("mcpclient: stdio server exited")
		}
		return rpcEnvelope{}, nil, redactSecrets(err, t.envSecrets...)
	}
	t.pending[id] = ch
	t.mu.Unlock()

	if err := t.writeFrame(ctx, body); err != nil {
		t.mu.Lock()
		delete(t.pending, id)
		t.mu.Unlock()
		return rpcEnvelope{}, nil, redactSecrets(err, t.envSecrets...)
	}

	select {
	case res := <-ch:
		if res.err != nil {
			return rpcEnvelope{}, nil, redactSecrets(res.err, t.envSecrets...)
		}
		if res.env.Error != nil {
			return rpcEnvelope{}, nil, redactSecrets(res.env.Error, t.envSecrets...)
		}
		return res.env, nil, nil
	case <-ctx.Done():
		t.mu.Lock()
		delete(t.pending, id)
		t.mu.Unlock()
		return rpcEnvelope{}, nil, ctx.Err()
	}
}

func (t *stdioTransport) notify(ctx context.Context, body []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.ensureStarted(); err != nil {
		return redactSecrets(err, t.envSecrets...)
	}
	if err := t.writeFrame(ctx, body); err != nil {
		return redactSecrets(err, t.envSecrets...)
	}
	return nil
}

func (t *stdioTransport) teardown(ctx context.Context, cmd *exec.Cmd, procDone, waitDone, writerDone <-chan struct{}) {
	// Close stdin immediately without waiting on a blocked writer mutex.
	t.closeStdin()

	if !waitForDone(procDone, ctx, stdioCloseGrace) {
		terminateProcessTree(cmd)
		if !waitForDone(procDone, ctx, stdioCloseGrace) {
			killProcessTree(cmd)
			<-procDone
		}
	}

	// Close local stdout/stderr read ends if pipes did not EOF promptly
	// (e.g. a descendant process inherited descriptors before hard kill).
	if !waitForDone(waitDone, nil, 50*time.Millisecond) {
		t.closeStdout()
		t.closeStderr()
	}
	<-waitDone
	if writerDone != nil {
		<-writerDone
	}
}

func (t *stdioTransport) close(ctx context.Context) error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		close(t.closedCh)
		started := t.started
		cmd := t.cmd
		procDone := t.procDone
		waitDone := t.waitDone
		writerDone := t.writerDone
		waiters := t.drainPendingLocked()
		t.mu.Unlock()

		notifyStdioWaiters(waiters, errors.New("mcpclient: stdio client closed"))
		if !started {
			return
		}
		t.teardown(ctx, cmd, procDone, waitDone, writerDone)
	})
	return t.closeErr
}

func waitForDone(done <-chan struct{}, ctx context.Context, grace time.Duration) bool {
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	default:
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	if ctx != nil {
		select {
		case <-done:
			return true
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// readLineBounded reads one '\n'-delimited line up to maxBytes.
// If a line exceeds maxBytes, the remainder of that line is discarded and errLineTooLong is returned.
func readLineBounded(r *bufio.Reader, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = defaultMaxResponseBytes
	}
	var buf []byte
	tooLong := false
	for {
		chunk, err := r.ReadSlice('\n')
		if !tooLong {
			if int64(len(buf))+int64(len(chunk)) > maxBytes {
				tooLong = true
				buf = nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		if err == nil {
			if tooLong {
				return nil, errLineTooLong
			}
			return buf, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if tooLong {
			return nil, errLineTooLong
		}
		return buf, err
	}
}

// safeSubprocessEnv inherits non-sensitive host environment variables and overlays explicit Config.Env entries.
func safeSubprocessEnv(extra map[string]string) []string {
	merged := make(map[string]string)
	for _, entry := range os.Environ() {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || k == "" {
			continue
		}
		if isSensitiveKey(k) {
			continue
		}
		merged[k] = v
	}
	for k, v := range extra {
		if strings.TrimSpace(k) == "" {
			continue
		}
		merged[k] = v
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}
