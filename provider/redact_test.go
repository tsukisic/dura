package provider

import (
	"errors"
	"fmt"
	"testing"
)

func TestRedactSecretsAPIErrorAndChain(t *testing.T) {
	origAPI := &APIError{
		StatusCode: 401,
		Code:       "bad_key_sk-secret-xyz",
		Message:    "rejected token sk-secret-xyz",
	}
	redacted := redactSecrets(fmt.Errorf("wrapped: %w", origAPI), "sk-secret-xyz")
	var gotAPI *APIError
	if !errors.As(redacted, &gotAPI) {
		t.Fatalf("expected *APIError via errors.As, got %T", redacted)
	}
	if gotAPI == origAPI {
		t.Fatalf("redactSecrets must copy *APIError instead of mutating original")
	}
	if gotAPI.Code != "bad_key_[redacted]" || gotAPI.Message != "rejected token [redacted]" {
		t.Fatalf("unexpected redacted APIError: %+v", gotAPI)
	}
	if origAPI.Code != "bad_key_sk-secret-xyz" || origAPI.Message != "rejected token sk-secret-xyz" {
		t.Fatalf("original APIError was mutated: %+v", origAPI)
	}

	type sentinelErr struct{ detail string }
	baseErr := errors.New("transport failed with sk-secret-xyz")
	nonAPI := redactSecrets(fmt.Errorf("outer: %w", baseErr), "sk-secret-xyz")
	if !errors.Is(nonAPI, baseErr) {
		t.Fatalf("non-API redacted error lost Unwrap chain")
	}
	if nonAPI.Error() != "outer: transport failed with [redacted]" {
		t.Fatalf("unexpected non-API message: %q", nonAPI.Error())
	}
	_ = sentinelErr{}
}
