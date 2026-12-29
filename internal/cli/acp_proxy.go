package cli

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/tsukisic/dura/internal/acpproxy"
)

var acpProxyDial = acpproxy.DialUnix

// proxyACPToDaemon keeps the package-local dial hook used by proxy tests while
// the implementation lives in internal/acpproxy.
func proxyACPToDaemon(ctx context.Context, sockPath string, timeout time.Duration, in io.Reader, out io.Writer) error {
	return acpproxy.ProxyToDaemonWithDial(ctx, sockPath, timeout, in, out, func(ctx context.Context, sockPath string, timeout time.Duration) (net.Conn, error) {
		return acpProxyDial(ctx, sockPath, timeout)
	})
}
