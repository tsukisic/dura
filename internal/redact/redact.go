// Package redact strips sensitive tokens from strings and error messages
// without breaking wrapped error chains.
package redact

import "strings"

const Placeholder = "[redacted]"

type redactedError struct {
	msg   string
	cause error
}

func (e redactedError) Error() string { return e.msg }
func (e redactedError) Unwrap() error { return e.cause }

// String replaces every non-empty secret in s with Placeholder and reports
// whether any replacement was made.
func String(s string, secrets ...string) (string, bool) {
	changed := false
	for _, secret := range secrets {
		if secret != "" && strings.Contains(s, secret) {
			s = strings.ReplaceAll(s, secret, Placeholder)
			changed = true
		}
	}
	return s, changed
}

// Error returns an error whose message has all non-empty secrets redacted while
// preserving err in its Unwrap chain. When err is nil or contains no secrets,
// err is returned unchanged.
func Error(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted, changed := String(msg, secrets...)
	if !changed {
		return err
	}
	return redactedError{msg: redacted, cause: err}
}
