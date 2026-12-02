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
	"strconv"
	"strings"
)

// transport abstracts JSON-RPC 2.0 request/notification delivery over Streamable HTTP or Stdio.
type transport interface {
	do(ctx context.Context, body []byte, withIdempotency bool) (rpcEnvelope, http.Header, error)
	notify(ctx context.Context, body []byte) error
	close(ctx context.Context) error
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  any             `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type incomingEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (in incomingEnvelope) toRPCEnvelope() (rpcEnvelope, bool) {
	id, ok := parseInt64ID(in.ID)
	if !ok {
		return rpcEnvelope{}, false
	}
	// Ignore server-to-client requests (have method and neither result nor error).
	if in.Method != "" && len(bytes.TrimSpace(in.Result)) == 0 && in.Error == nil {
		return rpcEnvelope{}, false
	}
	return rpcEnvelope{
		JSONRPC: in.JSONRPC,
		ID:      &id,
		Method:  in.Method,
		Result:  in.Result,
		Error:   in.Error,
	}, true
}

func parseInt64ID(raw json.RawMessage) (int64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	id, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func extractRequestID(body []byte) (int64, error) {
	var req struct {
		ID *int64 `json:"id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return 0, fmt.Errorf("mcpclient: decode request id: %w", err)
	}
	if req.ID == nil {
		return 0, errors.New("mcpclient: JSON-RPC request missing id")
	}
	return *req.ID, nil
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("mcpclient: RPC error %d: %s", e.Code, e.Message)
}

type httpStatusError struct {
	code         int
	body         string
	sessionID    string
	sessionEpoch uint64
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("mcpclient: HTTP %d: %s", e.code, e.body)
}

func readJSONResponse(r io.Reader, limit int64) (rpcEnvelope, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return rpcEnvelope{}, err
	}
	if int64(len(data)) > limit {
		return rpcEnvelope{}, errors.New("mcpclient: response exceeded size limit")
	}
	var env rpcEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return rpcEnvelope{}, fmt.Errorf("mcpclient: decode response: %w", err)
	}
	return env, nil
}

func readSSEResponse(r io.Reader, targetID int64, limit int64) (rpcEnvelope, error) {
	lr := &io.LimitedReader{R: r, N: limit + 1}
	scanner := bufio.NewScanner(lr)
	maxToken := int(min(limit+1, 16<<20))
	if maxToken < 16*1024 {
		maxToken = 16 * 1024
	}
	scanner.Buffer(make([]byte, 0, 16*1024), maxToken)
	var dataLines []string
	flush := func() (rpcEnvelope, bool, error) {
		if len(dataLines) == 0 {
			return rpcEnvelope{}, false, nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = nil
		var in incomingEnvelope
		if err := json.Unmarshal([]byte(payload), &in); err != nil {
			return rpcEnvelope{}, false, nil
		}
		env, ok := in.toRPCEnvelope()
		if ok && env.ID != nil && *env.ID == targetID {
			return env, true, nil
		}
		return rpcEnvelope{}, false, nil
	}
	for scanner.Scan() {
		if lr.N <= 0 {
			return rpcEnvelope{}, errors.New("mcpclient: SSE response exceeded size limit")
		}
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			if env, ok, err := flush(); err != nil || ok {
				return env, err
			}
			continue
		}
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if err := scanner.Err(); err != nil {
		return rpcEnvelope{}, err
	}
	if lr.N <= 0 {
		return rpcEnvelope{}, errors.New("mcpclient: SSE response exceeded size limit")
	}
	if env, ok, err := flush(); err != nil || ok {
		return env, err
	}
	return rpcEnvelope{}, errors.New("mcpclient: SSE stream ended without matching response")
}

type redactedError struct {
	msg   string
	cause error
}

func (e redactedError) Error() string { return e.msg }
func (e redactedError) Unwrap() error { return e.cause }

func redactString(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" && strings.Contains(s, secret) {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return s
}

func redactSecrets(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := redactString(msg, secrets...)
	if redacted == msg {
		return err
	}
	return redactedError{msg: redacted, cause: err}
}

func isSensitiveKey(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	for _, marker := range []string{"auth", "token", "secret", "key", "password", "passwd", "cookie", "credential"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func collectHeaderSecrets(headers map[string]string) []string {
	if len(headers) == 0 {
		return nil
	}
	var secrets []string
	for k, v := range headers {
		v = strings.TrimSpace(v)
		if v == "" || !isSensitiveKey(k) {
			continue
		}
		secrets = append(secrets, v)
		if lower := strings.ToLower(v); strings.HasPrefix(lower, "bearer ") {
			if raw := strings.TrimSpace(v[len("bearer "):]); raw != "" {
				secrets = append(secrets, raw)
			}
		} else if strings.HasPrefix(lower, "basic ") {
			if raw := strings.TrimSpace(v[len("basic "):]); raw != "" {
				secrets = append(secrets, raw)
			}
		}
	}
	return secrets
}
