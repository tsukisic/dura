package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/coder/websocket"

	"github.com/tsukisic/dura/acp"
)

const gatewayWSReadLimit = 16 << 20 // 16 MiB

func (d *Daemon) handleGatewayWS(w http.ResponseWriter, r *http.Request) {
	if err := validateGatewayOrigin(r, d.GatewayAddr(), d.cfg.GatewayAllowedOrigins); err != nil {
		http.Error(w, "forbidden origin: "+err.Error(), http.StatusForbidden)
		return
	}

	// Strict Origin CSWSH verification has already executed immediately above
	// via validateGatewayOrigin; InsecureSkipVerify lets coder/websocket accept
	// loopback aliases and configured GatewayAllowedOrigins consistently.
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
	})
	if err != nil {
		d.store.RecordEvent(context.WithoutCancel(d.loopCtx), "gateway", "ws_accept_error", "", "websocket accept failed", err.Error(), nil)
		return
	}
	conn.SetReadLimit(gatewayWSReadLimit)

	connCtx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stopAfter := context.AfterFunc(d.loopCtx, cancel)
	defer stopAfter()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	var alreadyClosed atomic.Bool
	var pumpWG sync.WaitGroup

	// Pump 1: WebSocket text frames -> acp.Server stdin pipe (inW).
	pumpWG.Add(1)
	go func() {
		defer pumpWG.Done()
		defer func() {
			if closeErr := inW.Close(); closeErr != nil {
				d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws_in_writer", "", closeErr, nil)
			}
			cancel()
		}()
		for {
			msgType, data, readErr := conn.Read(connCtx)
			if readErr != nil {
				return
			}
			if msgType != websocket.MessageText {
				alreadyClosed.Store(true)
				if cErr := conn.Close(websocket.StatusUnsupportedData, "text frames only"); cErr != nil && !isExpectedWSCloseErr(cErr) {
					d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws_unsupported", "", cErr, nil)
				}
				return
			}
			trimmed := bytes.TrimSpace(data)
			if len(trimmed) == 0 {
				continue
			}
			if bytes.ContainsAny(trimmed, "\r\n") && json.Valid(trimmed) {
				var compact bytes.Buffer
				if err := json.Compact(&compact, trimmed); err == nil {
					trimmed = compact.Bytes()
				}
			}
			frame := make([]byte, len(trimmed)+1)
			copy(frame, trimmed)
			frame[len(trimmed)] = '\n'
			if _, wErr := inW.Write(frame); wErr != nil {
				return
			}
		}
	}()

	// Pump 2: acp.Server stdout pipe (outR) -> WebSocket text frames.
	pumpWG.Add(1)
	go func() {
		defer pumpWG.Done()
		defer func() {
			if closeErr := outR.Close(); closeErr != nil {
				d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws_out_reader", "", closeErr, nil)
			}
			cancel()
		}()
		reader := bufio.NewReaderSize(outR, 64*1024)
		for {
			line, readErr := reader.ReadBytes('\n')
			if len(line) > 0 {
				trimmed := bytes.TrimRight(line, "\r\n")
				if len(trimmed) > 0 {
					if wErr := conn.Write(connCtx, websocket.MessageText, trimmed); wErr != nil {
						return
					}
				}
			}
			if readErr != nil {
				return
			}
		}
	}()

	backend := d.registry.NewConnBackend()
	srv := acp.NewServer(backend, inR, outW, d.cfg.Stderr)
	if serveErr := srv.Serve(connCtx); serveErr != nil && connCtx.Err() == nil && d.loopCtx.Err() == nil {
		d.store.RecordEvent(context.WithoutCancel(d.loopCtx), "gateway", "ws_serve_error", "", "gateway websocket ACP server error", serveErr.Error(), nil)
	}

	// Unblock both pump goroutines cleanly before waiting.
	if closeErr := outW.Close(); closeErr != nil {
		d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws_out_writer", "", closeErr, nil)
	}
	if closeErr := inR.Close(); closeErr != nil {
		d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws_in_reader", "", closeErr, nil)
	}
	cancel()
	pumpWG.Wait()

	if !alreadyClosed.Load() {
		code := websocket.StatusNormalClosure
		reason := ""
		if d.loopCtx.Err() != nil {
			code = websocket.StatusGoingAway
			reason = "daemon shutting down"
		}
		if cErr := conn.Close(code, reason); cErr != nil && !isExpectedWSCloseErr(cErr) {
			d.recordPersistError(context.WithoutCancel(d.loopCtx), "gateway", "close_ws", "", cErr, nil)
		}
	}
}

func isExpectedWSCloseErr(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		websocket.CloseStatus(err) != -1 {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "already wrote close") ||
		strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "WebSocket closed")
}
