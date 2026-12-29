package acpproxy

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

// DialTimeout is the default deadline for connecting to durad's acp.sock.
const DialTimeout = 2 * time.Second

// DialUnix stats then dials a Unix socket. On macOS, unix socket paths longer
// than 104 bytes fail dial with EINVAL before the kernel checks existence.
// Stat first so a missing socket in a deep HOME/TMPDIR cleanly reports ENOENT
// while EACCES still fails loudly.
func DialUnix(ctx context.Context, sockPath string, timeout time.Duration) (net.Conn, error) {
	if _, err := os.Stat(sockPath); err != nil {
		return nil, err
	}
	d := net.Dialer{Timeout: timeout}
	return d.DialContext(ctx, "unix", sockPath)
}

// IsDaemonUnavailableErr reports whether err indicates that durad is not
// listening on acp.sock (ENOENT / ECONNREFUSED). Permission errors, timeouts,
// and other failures return false so they preserve their direct connect error.
func IsDaemonUnavailableErr(err error) bool {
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

// ProxyToDaemon connects stdio to durad's acp.sock using DialUnix.
// Any dial failure (including ENOENT and ECONNREFUSED), permission error,
// timeout, or mid-stream disconnect returns an explicit non-nil error.
func ProxyToDaemon(ctx context.Context, sockPath string, timeout time.Duration, in io.Reader, out io.Writer) error {
	return ProxyToDaemonWithDial(ctx, sockPath, timeout, in, out, DialUnix)
}

type dialFunc func(context.Context, string, time.Duration) (net.Conn, error)

// ProxyToDaemonWithDial is ProxyToDaemon with an injectable dialer for tests.
func ProxyToDaemonWithDial(ctx context.Context, sockPath string, timeout time.Duration, in io.Reader, out io.Writer, dial dialFunc) error {
	if timeout <= 0 {
		timeout = DialTimeout
	}
	conn, err := dial(ctx, sockPath, timeout)
	if err != nil {
		if IsDaemonUnavailableErr(err) {
			return fmt.Errorf("dura-acp: durad is not running or unreachable at %s: %w (start durad first, e.g. run 'durad')", sockPath, err)
		}
		return fmt.Errorf("dura-acp: connect %s: %w", sockPath, err)
	}
	defer func() { _ = conn.Close() }()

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
		return nil
	}
	if outErr != nil {
		return fmt.Errorf("dura-acp: daemon connection lost mid-stream: %w", outErr)
	}
	if !clientEOF.Load() {
		// Daemon closed the socket BEFORE client closed stdin -> mid-stream disconnect!
		return errors.New("dura-acp: daemon disconnected mid-stream (unexpected EOF)")
	}
	// Wait briefly for in->conn goroutine to finish cleanly.
	select {
	case inErr := <-inErrCh:
		if inErr != nil && !errors.Is(inErr, net.ErrClosed) {
			return fmt.Errorf("dura-acp: write to daemon failed mid-stream: %w", inErr)
		}
	case <-time.After(2 * time.Second):
	}
	return nil
}
