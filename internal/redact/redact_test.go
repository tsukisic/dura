package redact

import (
	"errors"
	"fmt"
	"testing"
)

type customErr struct {
	detail string
}

func (e *customErr) Error() string { return "boom: " + e.detail }

func TestStringAndErrorPreservesChain(t *testing.T) {
	got, changed := String("Bearer sk-top-secret-123 ok", "", "sk-top-secret-123")
	if !changed || got != "Bearer [redacted] ok" {
		t.Fatalf("String = (%q, %v)", got, changed)
	}
	orig := &customErr{detail: "token=abc-999"}
	wrapped := fmt.Errorf("request failed: %w", orig)
	redacted := Error(wrapped, "abc-999")
	if redacted.Error() != "request failed: boom: token=[redacted]" {
		t.Fatalf("Error = %q", redacted.Error())
	}
	var target *customErr
	if !errors.As(redacted, &target) || target != orig {
		t.Fatalf("errors.As lost original customErr: target=%v", target)
	}
	if !errors.Is(redacted, orig) {
		t.Fatalf("errors.Is lost original error")
	}
	// No match returns original error directly.
	same := Error(orig, "not-present")
	if same != orig { //nolint:errorlint // intentionally verifying unwrapped error identity
		t.Fatalf("expected original error when no secret matches")
	}
}
