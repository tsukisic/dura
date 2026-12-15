package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/tui"
)

type daemonFrame struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *acp.RPCError   `json:"error,omitempty"`
}

type daemonRPC struct {
	ctx       context.Context
	cancel    context.CancelFunc
	conn      net.Conn
	transport *acp.Transport
	ui        *tui.UI
	stderr    io.Writer
	update    func(daemonFrame)
	seq       atomic.Uint64
	mu        sync.Mutex
	pending   map[string]chan daemonFrame
	dialogs   map[string]context.CancelFunc
	readErr   error
}

func newDaemonRPC(ctx context.Context, conn net.Conn, ui *tui.UI, stderr io.Writer, update func(daemonFrame)) *daemonRPC {
	ctx, cancel := context.WithCancel(ctx)
	r := &daemonRPC{ctx: ctx, cancel: cancel, conn: conn, transport: acp.NewTransport(conn, daemonSocketWriter{conn}), ui: ui, stderr: stderr,
		update: update, pending: make(map[string]chan daemonFrame), dialogs: make(map[string]context.CancelFunc)}
	// Writes must also unblock if the terminal exits during a large prompt.
	context.AfterFunc(ctx, func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			_, _ = fmt.Fprintf(stderr, "close durad ACP socket: %v\n", err)
		}
	})
	go r.read()
	return r
}

func (r *daemonRPC) call(ctx context.Context, method string, params, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id := strconv.FormatUint(r.seq.Add(1), 10)
	waiter := make(chan daemonFrame, 1)
	r.mu.Lock()
	r.pending[id] = waiter
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.pending, id); r.mu.Unlock() }()
	// The socket writer bounds writes independently of the response wait.
	if err := r.transport.SendRequest(json.RawMessage(id), method, params); err != nil {
		return err
	}
	select {
	case frame := <-waiter:
		if frame.Error != nil {
			return frame.Error
		}
		if out == nil {
			return nil
		}
		return json.Unmarshal(frame.Result, out)
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		r.mu.Lock()
		err := r.readErr
		r.mu.Unlock()
		if err == nil {
			err = r.ctx.Err()
		}
		return fmt.Errorf("durad connection closed: %w", err)
	}
}

func (r *daemonRPC) read() {
	defer r.cancel()
	for {
		line, err := r.transport.ReadLine()
		if err != nil {
			r.mu.Lock()
			r.readErr = err
			r.mu.Unlock()
			return
		}
		var frame daemonFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			r.mu.Lock()
			r.readErr = err
			r.mu.Unlock()
			return
		}
		switch {
		case frame.Method == "$/cancel_request":
			var p struct {
				RequestID json.RawMessage `json:"requestId"`
			}
			if json.Unmarshal(frame.Params, &p) == nil {
				r.mu.Lock()
				cancel := r.dialogs[string(p.RequestID)]
				r.mu.Unlock()
				if cancel != nil {
					cancel()
				}
			}
		case frame.Method != "" && len(frame.ID) > 0:
			r.startDialog(frame)
		case frame.Method != "":
			r.update(frame)
		default:
			r.mu.Lock()
			waiter := r.pending[string(frame.ID)]
			r.mu.Unlock()
			if waiter != nil {
				waiter <- frame
			}
		}
	}
}

func (r *daemonRPC) startDialog(frame daemonFrame) {
	ctx, cancel := context.WithCancel(r.ctx)
	id := string(frame.ID)
	r.mu.Lock()
	r.dialogs[id] = cancel
	r.mu.Unlock()
	go func() {
		defer func() { cancel(); r.mu.Lock(); delete(r.dialogs, id); r.mu.Unlock() }()
		result, err := r.dialog(ctx, frame)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			err = r.transport.SendError(frame.ID, acp.ErrCodeInvalidParams, err.Error(), nil)
		} else {
			err = r.transport.SendResponse(frame.ID, result)
		}
		if err != nil && r.ctx.Err() == nil {
			_, _ = fmt.Fprintf(r.stderr, "durad dialog reply: %v\n", err)
		}
	}()
}

func (r *daemonRPC) controlContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.ctx, 5*time.Second)
}

type daemonSocketWriter struct{ net.Conn }

func (w daemonSocketWriter) Write(p []byte) (int, error) {
	if err := w.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return 0, err
	}
	return w.Conn.Write(p)
}
