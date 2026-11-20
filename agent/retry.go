package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"time"
)

// ModelRetryError lets a provider report a transient failure and the server's
// requested delay. Zero delay leaves the backoff to the caller.
type ModelRetryError interface {
	error
	ModelRetryAdvice() (after time.Duration, retry bool)
}

// ModelRetryAdvice honors cancellation, then a provider's classification,
// then recognizes common transport failures.
func ModelRetryAdvice(err error) (time.Duration, bool) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return 0, false
	}
	var advice ModelRetryError
	if errors.As(err, &advice) {
		return advice.ModelRetryAdvice()
	}
	var networkErr net.Error
	temporary := errors.As(err, &networkErr) && (networkErr.Timeout() || networkErr.Temporary())
	return 0, temporary || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}
