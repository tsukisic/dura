package mcptools

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func connect(ctx context.Context, cwd string, cfg config) (*server, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout())
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var transport mcp.Transport
	var err error
	if cfg.URL != "" {
		transport, err = httpTransport(cfg)
	} else {
		transport, err = commandTransport(cwd, cfg)
	}
	if err != nil {
		return nil, err
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "gopi", Version: "1"}, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{},
	})
	session, err := connectClient(ctx, client, transport)
	if err != nil {
		return nil, err
	}
	info := session.InitializeResult()
	description := strings.TrimSpace(cfg.Description)
	if description == "" {
		description = strings.TrimSpace(info.Instructions)
	}
	description, _, _ = strings.Cut(description, "\n")
	return &server{
		config: cfg, session: session, description: strings.TrimSpace(description),
		resources: info.Capabilities != nil && info.Capabilities.Resources != nil,
	}, nil
}

type setupContextKey struct{}

func mcpSetupContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, setupContextKey{}, ctx)
}

func connectClient(ctx context.Context, client *mcp.Client, transport mcp.Transport) (*mcp.ClientSession, error) {
	if _, http := transport.(*mcp.StreamableClientTransport); http {
		ctx = mcpSetupContext(ctx)
	}
	return client.Connect(ctx, transport, nil)
}

func expandHome(value string) (string, error) {
	if !strings.HasPrefix(value, "~/") {
		return value, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, value[2:]), nil
}

func commandTransport(cwd string, cfg config) (mcp.Transport, error) {
	dir, err := expandHome(cfg.CWD)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(cwd, dir)
	}
	command, err := expandHome(cfg.Command)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(command) && (strings.ContainsRune(command, '/') || strings.ContainsRune(command, filepath.Separator)) {
		command = filepath.Join(dir, command)
	}
	args := make([]string, len(cfg.Args))
	for i, arg := range cfg.Args {
		args[i], err = expandHome(arg)
		if err != nil {
			return nil, err
		}
	}
	cmd := exec.Command(command, args...)
	cmd.Dir = dir
	cmd.Env = cmd.Environ()
	for key, value := range cfg.Env {
		if key == "" || strings.ContainsAny(key, "=\x00") {
			return nil, errors.New("invalid stdio environment key")
		}
		value, err = expandEnv(value)
		if err != nil {
			return nil, fmt.Errorf("stdio environment %q: %w", key, err)
		}
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	return &mcp.CommandTransport{Command: cmd, TerminateDuration: time.Second}, nil
}

func httpTransport(cfg config) (mcp.Transport, error) {
	headers := make(http.Header)
	for raw, template := range cfg.Headers {
		key := http.CanonicalHeaderKey(raw)
		if key == "" || strings.ContainsAny(key, " \t\r\n:") {
			return nil, errors.New("invalid HTTP header name")
		}
		if _, exists := headers[key]; exists {
			return nil, fmt.Errorf("duplicate HTTP header %q", key)
		}
		value, err := expandEnv(template)
		if err != nil {
			return nil, fmt.Errorf("HTTP header %q: %w", key, err)
		}
		if strings.ContainsAny(value, "\r\n\x00") {
			return nil, fmt.Errorf("invalid value for HTTP header %q", key)
		}
		headers.Set(key, value)
	}
	client := &http.Client{
		Transport: headerTransport{headers: headers, base: http.DefaultTransport},
		// Configured credentials are scoped to the exact MCP endpoint.
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &mcp.StreamableClientTransport{Endpoint: cfg.URL, HTTPClient: client}, nil
}

type headerTransport struct {
	headers http.Header
	base    http.RoundTripper
}

func (t headerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	// The SDK detaches its best-effort cancellation notification. Waiting for this
	// POST during connection setup or discovery can hold up session cleanup. Established session GET and DELETE stay usable.
	if request.Method == http.MethodPost {
		if setup, ok := request.Context().Value(setupContextKey{}).(context.Context); ok && setup.Err() != nil {
			return nil, setup.Err()
		}
	}
	request = request.Clone(request.Context())
	for key, values := range t.headers {
		if _, exists := request.Header[key]; !exists {
			request.Header[key] = values
		}
	}
	return t.base.RoundTrip(request)
}
