package daemon

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const GatewayTokenFilename = "gateway.token"

type (
	gatewayRequestContextKey struct{}
	gatewayBearerContextKey  struct{}
)

// DefaultGatewayTokenPath returns <dataDir>/gateway.token.
func DefaultGatewayTokenPath(dataDir string) string {
	return filepath.Join(dataDir, GatewayTokenFilename)
}

func isGatewayRequest(ctx context.Context) bool {
	v, _ := ctx.Value(gatewayRequestContextKey{}).(bool)
	return v
}

func hasValidGatewayBearer(ctx context.Context) bool {
	v, _ := ctx.Value(gatewayBearerContextKey{}).(bool)
	return v
}

func generateRandomHex(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("daemon: generate random secret: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

func validateGatewayListenAddr(addr string, allowRemote bool) error {
	trimmed := strings.TrimSpace(addr)
	host, port, err := net.SplitHostPort(trimmed)
	if err != nil {
		return fmt.Errorf("daemon: invalid gateway address %q: %w", addr, err)
	}
	if strings.TrimSpace(port) == "" {
		return fmt.Errorf("daemon: invalid gateway address %q: port is required", addr)
	}
	if allowRemote {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "localhost", "127.0.0.1", "::1":
		return nil
	default:
		return fmt.Errorf("daemon: gateway address %q binds non-loopback host %q; pass --allow-remote to allow non-loopback bindings", addr, host)
	}
}

func resolveGatewayToken(ctx context.Context, dataDir, configured string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if tok := strings.TrimSpace(configured); tok != "" {
		return tok, nil
	}
	tokenPath := DefaultGatewayTokenPath(dataDir)
	raw, err := os.ReadFile(tokenPath)
	if err == nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if chmodErr := os.Chmod(tokenPath, 0o600); chmodErr != nil {
			return "", fmt.Errorf("daemon: enforce 0600 on %s: %w", tokenPath, chmodErr)
		}
		if tok := strings.TrimSpace(string(raw)); tok != "" {
			return tok, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("daemon: read gateway token %s: %w", tokenPath, err)
	}

	if err := ctx.Err(); err != nil {
		return "", err
	}
	tok, err := generateRandomHex(32)
	if err != nil {
		return "", err
	}
	if err := writeFileAtomic0600(ctx, tokenPath, []byte(tok+"\n")); err != nil {
		return "", fmt.Errorf("daemon: write gateway token %s: %w", tokenPath, err)
	}
	return tok, nil
}

func writeFileAtomic0600(ctx context.Context, path string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp.*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := func(cause error) error {
		if remErr := os.Remove(tmpPath); remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
			return errors.Join(cause, remErr)
		}
		return cause
	}
	if err := tmp.Chmod(0o600); err != nil {
		return cleanupTmp(errors.Join(err, tmp.Close()))
	}
	if err := ctx.Err(); err != nil {
		return cleanupTmp(errors.Join(err, tmp.Close()))
	}
	if _, err := tmp.Write(data); err != nil {
		return cleanupTmp(errors.Join(err, tmp.Close()))
	}
	if err := ctx.Err(); err != nil {
		return cleanupTmp(errors.Join(err, tmp.Close()))
	}
	if err := tmp.Sync(); err != nil {
		return cleanupTmp(errors.Join(err, tmp.Close()))
	}
	if err := tmp.Close(); err != nil {
		return cleanupTmp(err)
	}
	if err := ctx.Err(); err != nil {
		return cleanupTmp(err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return cleanupTmp(err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

func extractBearerToken(r *http.Request) (string, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if auth == "" {
		return "", false
	}
	scheme, rest, ok := strings.Cut(auth, " ")
	if !ok || !strings.EqualFold(strings.TrimSpace(scheme), "bearer") {
		return "", false
	}
	tok := strings.TrimSpace(rest)
	if tok == "" {
		return "", false
	}
	return tok, true
}

func constantTimeTokenEqual(a, b string) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func isWebhookRequestPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/daemon/webhooks/")
	if !ok || rest == "" || rest == "." || rest == ".." || strings.Contains(rest, "/") {
		return false
	}
	return true
}

func normalizeOrigin(raw string) (scheme, host, hostname, port string, err error) {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimRight(trimmed, "/")
	if trimmed == "" || strings.EqualFold(trimmed, "null") {
		return "", "", "", "", errors.New("null or empty origin")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", "", "", "", fmt.Errorf("malformed origin: %w", err)
	}
	scheme = strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", "", "", fmt.Errorf("unsupported origin scheme %q", u.Scheme)
	}
	if u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", "", "", "", fmt.Errorf("invalid origin %q", raw)
	}
	host = strings.ToLower(u.Host)
	hostname = strings.ToLower(u.Hostname())
	port = u.Port()
	if port == "" {
		if scheme == "http" {
			port = "80"
		} else {
			port = "443"
		}
	}
	return scheme, host, hostname, port, nil
}

func validateGatewayOrigin(r *http.Request, boundAddr string, allowedOrigins []string) error {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return nil
	}
	scheme, host, hostname, port, err := normalizeOrigin(origin)
	if err != nil {
		return err
	}
	normalized := scheme + "://" + host

	for _, allowed := range allowedOrigins {
		aScheme, aHost, _, _, aErr := normalizeOrigin(allowed)
		if aErr != nil {
			continue
		}
		if normalized == aScheme+"://"+aHost {
			return nil
		}
	}

	if _, boundPort, splitErr := net.SplitHostPort(boundAddr); splitErr == nil && boundPort != "" {
		switch hostname {
		case "127.0.0.1", "::1", "localhost":
			if port == boundPort {
				return nil
			}
		}
	}

	return fmt.Errorf("origin %q is not permitted", origin)
}

func (d *Daemon) newGatewayHandler() http.Handler {
	gwMux := http.NewServeMux()
	gwMux.HandleFunc("GET /v1/ws", d.handleGatewayWS)
	gwMux.HandleFunc("GET /v1/events", d.handleEventsSSE)
	d.registerDaemonHTTPHandlers(gwMux)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, hasBearer := extractBearerToken(r)
		bearerValid := hasBearer && constantTimeTokenEqual(tok, d.gatewayToken)

		ctx := context.WithValue(r.Context(), gatewayRequestContextKey{}, true)
		ctx = context.WithValue(ctx, gatewayBearerContextKey{}, bearerValid)

		if r.Method == http.MethodPost && isWebhookRequestPath(r.URL.Path) {
			// Per-loop webhook auth (HMAC-SHA256 / per-loop Bearer, or Gateway
			// Bearer fallback when the loop has no webhookSecret) is enforced
			// inside handleWebhook.
			gwMux.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		if !bearerValid {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		gwMux.ServeHTTP(w, r.WithContext(ctx))
	})
}
