package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	acpProxyDialTimeout = 2 * time.Second
	acpProxyDial        = func(ctx context.Context, sockPath string, timeout time.Duration) (net.Conn, error) {
		// On macOS, unix socket paths longer than 104 bytes fail dial with EINVAL
		// before the kernel checks existence. Stat first so a missing socket in a
		// deep HOME/TMPDIR cleanly reports ENOENT while EACCES still fails loudly.
		if _, err := os.Stat(sockPath); err != nil {
			return nil, err
		}
		d := net.Dialer{Timeout: timeout}
		return d.DialContext(ctx, "unix", sockPath)
	}
)

// isACPFallbackDialErr returns true ONLY for pre-first-byte ENOENT or
// ECONNREFUSED, indicating durad is not running and standalone fallback is safe.
// Permission errors (EACCES/EPERM), timeouts, and other errors MUST NOT fall back.
func isACPFallbackDialErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	return errors.Is(err, syscall.ENOENT) || errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

// proxyACPToDaemon connects stdio to durad's acp.sock.
// Returns fallback=true ONLY if initial pre-first-byte dial failed with ENOENT
// or ECONNREFUSED. Permission errors, timeouts, and mid-stream disconnects
// always return fallback=false with an explicit non-nil error.
func proxyACPToDaemon(ctx context.Context, sockPath string, timeout time.Duration, in io.Reader, out io.Writer) (fallback bool, err error) {
	if timeout <= 0 {
		timeout = acpProxyDialTimeout
	}
	conn, err := acpProxyDial(ctx, sockPath, timeout)
	if err != nil {
		if isACPFallbackDialErr(err) {
			return true, nil
		}
		return false, fmt.Errorf("dura-acp: connect %s: %w", sockPath, err)
	}
	defer conn.Close()

	stopClose := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopClose()

	var clientEOF atomic.Bool
	inErrCh := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(conn, in)
		if copyErr == nil {
			clientEOF.Store(true)
			if uc, ok := conn.(*net.UnixConn); ok {
				_ = uc.CloseWrite()
			}
		}
		inErrCh <- copyErr
	}()

	_, outErr := io.Copy(out, conn)

	// Daemon closed stream cleanly or with error.
	if ctx.Err() != nil {
		return false, nil
	}
	if outErr != nil {
		return false, fmt.Errorf("dura-acp: daemon connection lost mid-stream: %w", outErr)
	}
	if !clientEOF.Load() {
		// Daemon closed the socket BEFORE client closed stdin -> mid-stream disconnect!
		return false, errors.New("dura-acp: daemon disconnected mid-stream (unexpected EOF)")
	}
	// Wait briefly for in->conn goroutine to finish cleanly.
	select {
	case inErr := <-inErrCh:
		if inErr != nil && !errors.Is(inErr, net.ErrClosed) {
			return false, fmt.Errorf("dura-acp: write to daemon failed mid-stream: %w", inErr)
		}
	case <-time.After(2 * time.Second):
	}
	return false, nil
}
