package extensions

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

const (
	shutdownTimeout       = time.Second
	outboundCapacity      = 256
	incrementalEventLimit = outboundCapacity / 2
)

type wireMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      uint64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("RPC error %d: %s", e.Code, e.Message)
}

type reply struct {
	result     json.RawMessage
	err        *rpcError
	progress   *string
	modelDelta json.RawMessage
}

type pendingCall struct {
	ctx       context.Context
	responses chan reply
}

type process struct {
	path             string
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	stdout           io.ReadCloser
	out              chan []byte
	lifetime         context.Context
	cancelLifetime   context.CancelFunc
	ui               *sdk.UI
	uiCtx            context.Context
	stopUI           context.CancelFunc
	autocompleteCtx  context.Context
	stopAutocomplete context.CancelFunc
	uiScope          string
	uiMu             sync.Mutex
	uiActive         bool
	uiStaged         []sdk.UIRequest
	uiConfig         *sdk.UIConfig
	uiEditorCancel   context.CancelFunc

	mu                sync.Mutex
	pending           map[uint64]pendingCall
	dead              chan struct{}
	failure           error
	sequence          atomic.Uint64
	updateResources   func(context.Context, ResourceUpdate) error
	resourceCtx       context.Context
	cancelResources   context.CancelFunc
	updatingResources bool
	resourceRevision  uint64

	graceful atomic.Bool
	reaped   chan struct{}
	waitErr  error
}

func startProcess(path string, spec launchSpec, ui *sdk.UI) (*process, error) {
	cmd := exec.Command(spec.Command, spec.Args...)
	cmd.Dir = spec.Dir
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		input.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		input.Close()
		output.Close()
		return nil, err
	}
	lifetime, cancelLifetime := context.WithCancel(context.Background())
	uiCtx, stopUI := context.WithCancel(lifetime)
	autocompleteCtx, stopAutocomplete := context.WithCancel(uiCtx)
	process := &process{
		path: path, cmd: cmd, stdin: input, stdout: output, out: make(chan []byte, outboundCapacity),
		lifetime: lifetime, cancelLifetime: cancelLifetime,
		autocompleteCtx: autocompleteCtx, stopAutocomplete: stopAutocomplete,
		ui: ui, uiCtx: uiCtx, stopUI: stopUI, uiScope: rand.Text(),
		pending: make(map[uint64]pendingCall), dead: make(chan struct{}), reaped: make(chan struct{}),
	}
	go process.writeLoop()
	go func() {
		err := process.readLoop(output)
		process.stop(err, !process.graceful.Load() || err != io.EOF)
		process.waitErr = cmd.Wait()
		close(process.reaped)
	}()
	return process, nil
}

func encodeMessage(id uint64, method string, params any) ([]byte, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(wireMessage{JSONRPC: "2.0", ID: id, Method: method, Params: raw})
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func (p *process) call(ctx context.Context, method string, params, target any, progress func(string)) error {
	return p.callWithDeltas(ctx, method, params, target, progress, nil)
}

func (p *process) callWithDeltas(ctx context.Context, method string, params, target any, progress func(string), emit func(agent.Block) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	id := p.sequence.Add(1)
	data, err := encodeMessage(id, method, params)
	if err != nil {
		return err
	}
	responses := make(chan reply, 128)
	p.mu.Lock()
	if p.failure != nil {
		err := p.failure
		p.mu.Unlock()
		return err
	}
	p.pending[id] = pendingCall{ctx: ctx, responses: responses}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.pending, id)
		p.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.dead:
		return p.failureError()
	case p.out <- data:
	}
	for {
		var response reply
		select {
		case <-ctx.Done():
			p.cancel(id)
			return ctx.Err()
		case response = <-responses:
		case <-p.dead:
			select {
			case response = <-responses:
			default:
				return p.failureError()
			}
		}
		if err := ctx.Err(); err != nil {
			p.cancel(id)
			return err
		}
		if response.modelDelta != nil {
			if emit != nil {
				var block agent.Block
				err := json.Unmarshal(response.modelDelta, &block)
				if err == nil {
					err = validateModelBlock(block)
				}
				if err == nil {
					err = emit(block)
				}
				if err != nil {
					p.cancel(id)
					return fmt.Errorf("extension %s %s delta: %w", p.path, method, err)
				}
			}
			continue
		}
		if response.progress != nil {
			if progress != nil {
				progress(*response.progress)
			}
			continue
		}
		if response.err != nil {
			return fmt.Errorf("extension %s %s: %w", p.path, method, response.err)
		}
		if len(response.result) == 0 || string(response.result) == "null" {
			return fmt.Errorf("extension %s %s returned an empty result", p.path, method)
		}
		if err := json.Unmarshal(response.result, target); err != nil {
			return fmt.Errorf("extension %s %s result: %w", p.path, method, err)
		}
		return ctx.Err()
	}
}

func (p *process) cancel(id uint64) {
	data, err := encodeMessage(0, "$/cancelRequest", struct {
		ID uint64 `json:"id"`
	}{id})
	if err == nil {
		select {
		case p.out <- data:
		default:
		}
	}
}

func (p *process) notify(data []byte) {
	select {
	case <-p.dead:
		return
	default:
	}
	select {
	case <-p.dead:
	case p.out <- data:
	default:
		p.stop(errors.New("outbound queue is full"), true)
	}
}

// Incremental events are best effort. Reserve room in the same FIFO for
// lifecycle events, requests, and responses without delaying session listeners.
func (p *process) notifyIncremental(data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failure != nil || len(p.out) >= incrementalEventLimit {
		return
	}
	select {
	case p.out <- data:
	default:
	}
}

func (p *process) readLoop(output io.Reader) error {
	scanner := bufio.NewScanner(output)
	scanner.Buffer(make([]byte, 4096), 8<<20)
	for scanner.Scan() {
		var message wireMessage
		if err := json.Unmarshal(scanner.Bytes(), &message); err != nil {
			return fmt.Errorf("decode stdout: %w", err)
		}
		if message.JSONRPC != "2.0" {
			return errors.New("expected JSON-RPC 2.0 message")
		}
		switch {
		case message.Method == "resources/update":
			p.handleResourceUpdate(message)
		case message.Method == "model/delta" && message.ID == 0:
			var params struct {
				ID    uint64          `json:"id"`
				Block json.RawMessage `json:"block"`
			}
			if err := json.Unmarshal(message.Params, &params); err != nil {
				return fmt.Errorf("decode model delta: %w", err)
			}
			if len(params.Block) == 0 {
				params.Block = json.RawMessage("null")
			}
			if err := p.deliver(params.ID, reply{modelDelta: params.Block}); err != nil {
				return err
			}
		case message.Method == "ui/request":
			p.handleUI(message)
		case message.Method == "tool/progress" && message.ID == 0:
			var params struct {
				ID   uint64 `json:"id"`
				Text string `json:"text"`
			}
			if err := json.Unmarshal(message.Params, &params); err != nil {
				return fmt.Errorf("decode tool progress: %w", err)
			}
			if err := p.deliver(params.ID, reply{progress: &params.Text}); err != nil {
				return err
			}
		case message.Method == "" && message.ID != 0:
			if err := p.deliver(message.ID, reply{result: message.Result, err: message.Error}); err != nil {
				return err
			}
		case message.ID != 0:
			return errors.New("extension sent a request to the host")
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.EOF
}

func (p *process) respond(id uint64, result any, rpcErr *rpcError) {
	if id == 0 {
		return
	}
	message := wireMessage{JSONRPC: "2.0", ID: id, Error: rpcErr}
	if rpcErr == nil {
		message.Result, _ = json.Marshal(result)
	}
	data, err := json.Marshal(message)
	if err == nil {
		p.notify(append(data, '\n'))
	}
}

func (p *process) deliver(id uint64, result reply) error {
	p.mu.Lock()
	recipient, ok := p.pending[id]
	p.mu.Unlock()
	if !ok {
		return nil
	}
	select {
	case <-recipient.ctx.Done():
		return nil
	case <-p.dead:
		return p.failureError()
	case recipient.responses <- result:
		return nil
	}
}

func (p *process) writeLoop() {
	for {
		select {
		case <-p.dead:
			return
		case data := <-p.out:
			if data == nil {
				p.stdin.Close()
				return
			}
			if _, err := p.stdin.Write(data); err != nil {
				p.stop(err, !p.graceful.Load())
				return
			}
		}
	}
}

func (p *process) stop(err error, kill bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failure == nil {
		p.failure = fmt.Errorf("extension %s: %w", p.path, err)
		p.cancelLifetime()
		close(p.dead)
		if kill {
			p.kill()
		}
		p.stdin.Close()
	}
}

func (p *process) failureError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failure
}

func (p *process) kill() {
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
}

func (p *process) close() error {
	p.graceful.Store(true)
	timer := time.NewTimer(shutdownTimeout)
	defer timer.Stop()
	select {
	case <-p.dead:
	case p.out <- nil:
	case <-timer.C:
		return p.forceClose()
	}
	select {
	case <-p.reaped:
		if err := p.failureError(); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if p.waitErr != nil {
			return fmt.Errorf("extension %s: %w", p.path, p.waitErr)
		}
		return nil
	case <-timer.C:
		return p.forceClose()
	}
}

func (p *process) forceClose() error {
	select {
	case <-p.reaped:
		return nil
	default:
	}
	p.cancelLifetime()
	p.kill()
	p.stdin.Close()
	p.stdout.Close()
	return fmt.Errorf("extension %s: shutdown timed out", p.path)
}
