package mcpclient

import (
	"errors"
	"fmt"
	"testing"
)

type mcpSentinelErr struct{ raw string }

func (e *mcpSentinelErr) Error() string { return "mcp err: " + e.raw }

func TestRedactSecretsPreservesErrorChain(t *testing.T) {
	t.Parallel()
	orig := &mcpSentinelErr{raw: "Authorization: Bearer tok-secret-9"}
	wrapped := fmt.Errorf("call failed: %w", orig)
	redacted := redactSecrets(wrapped, "tok-secret-9")
	if redacted.Error() != "call failed: mcp err: Authorization: Bearer [redacted]" {
		t.Fatalf("unexpected redacted message: %q", redacted.Error())
	}
	var got *mcpSentinelErr
	if !errors.As(redacted, &got) || got != orig {
		t.Fatalf("errors.As failed to preserve original error chain: %v", got)
	}
}
