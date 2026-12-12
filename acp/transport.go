package acp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

const maxLineBytes = 32 << 20 // 32 MiB ceiling for prompts containing embedded resources/images.

// Transport reads and writes newline-delimited JSON-RPC 2.0 frames.
type Transport struct {
	reader *bufio.Reader
	writer io.Writer
	mu     sync.Mutex
}

// NewTransport constructs an NDJSON-RPC transport over r and w.
func NewTransport(r io.Reader, w io.Writer) *Transport {
	return &Transport{
		reader: bufio.NewReaderSize(r, 64*1024),
		writer: w,
	}
}

// ReadLine reads the next non-empty line without trailing CR/LF.
// Returns io.EOF when the input stream ends cleanly.
func (t *Transport) ReadLine() ([]byte, error) {
	for {
		var buf bytes.Buffer
		for {
			chunk, isPrefix, err := t.reader.ReadLine()
			if err != nil {
				if errors.Is(err, io.EOF) && buf.Len() > 0 {
					break
				}
				return nil, err
			}
			if buf.Len()+len(chunk) > maxLineBytes {
				return nil, fmt.Errorf("acp: incoming frame exceeds %d bytes", maxLineBytes)
			}
			buf.Write(chunk)
			if !isPrefix {
				break
			}
		}
		line := bytes.TrimSpace(buf.Bytes())
		if len(line) == 0 {
			continue
		}
		return line, nil
	}
}

// SendResponse writes a successful JSON-RPC 2.0 response frame.
func (t *Transport) SendResponse(id json.RawMessage, result any) error {
	if result == nil {
		result = map[string]any{}
	}
	return t.writeJSON(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

// SendError writes a JSON-RPC 2.0 error response frame.
func (t *Transport) SendError(id json.RawMessage, code int, message string, data any) error {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	return t.writeJSON(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &RPCError{
			Code:    code,
			Message: message,
			Data:    data,
		},
	})
}

// SendRequest writes an agent-to-client JSON-RPC 2.0 request frame. The id is
// echoed back by the client in its response frame.
func (t *Transport) SendRequest(id json.RawMessage, method string, params any) error {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	return t.writeJSON(rpcOutboundRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
}

// SendNotification writes a JSON-RPC 2.0 notification frame.
func (t *Transport) SendNotification(method string, params any) error {
	return t.writeJSON(rpcNotification{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
	})
}

func (t *Transport) writeJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	t.mu.Lock()
	defer t.mu.Unlock()
	n, err := t.writer.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
