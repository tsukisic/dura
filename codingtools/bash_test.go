package codingtools

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func unsetEnvForTest(t *testing.T, key string) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if had {
			if err := os.Setenv(key, prev); err != nil {
				t.Errorf("restore %s: %v", key, err)
			}
		} else {
			if err := os.Unsetenv(key); err != nil {
				t.Errorf("cleanup unset %s: %v", key, err)
			}
		}
	})
}

func envMap(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, entry := range env {
		if k, v, ok := strings.Cut(entry, "="); ok {
			m[k] = v
		}
	}
	return m
}

func TestBashToolAndBackendDefaultTimeout(t *testing.T) {
	prev := defaultBashTimeout
	defaultBashTimeout = 200 * time.Millisecond
	t.Cleanup(func() { defaultBashTimeout = prev })

	dir := t.TempDir()
	raw := json.RawMessage(`{"command":"sleep 5"}`)

	t.Run("bashTool applies default timeout with formatted message", func(t *testing.T) {
		_, err := bashTool(t.Context(), dir, raw, nil)
		if err == nil {
			t.Fatal("expected timeout error from bashTool")
		}
		if !strings.Contains(err.Error(), "Command timed out after 0.2 seconds") {
			t.Fatalf("bashTool err = %q, want default timeout message", err.Error())
		}
	})

	t.Run("backendBash applies default timeout without misreporting aborted", func(t *testing.T) {
		backend, err := NewRestrictedHostBackend(dir, false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				t.Errorf("close backend: %v", closeErr)
			}
		}()

		_, err = backendBash(t.Context(), backend, raw, nil)
		if err == nil {
			t.Fatal("expected timeout error from backendBash")
		}
		if !strings.Contains(err.Error(), "Command timed out after 0.2 seconds") {
			t.Fatalf("backendBash err = %q, want default timeout message", err.Error())
		}
		if strings.Contains(err.Error(), "Command aborted") {
			t.Fatalf("backendBash err = %q, must not misreport Command aborted", err.Error())
		}
	})

	t.Run("explicit timeout overrides default on both chains", func(t *testing.T) {
		// Shorten default below sleep duration, but pass explicit timeout longer than sleep.
		defaultBashTimeout = 100 * time.Millisecond
		cmdRaw := json.RawMessage(`{"command":"sleep 0.25 && echo ok","timeout":5}`)

		blocks, err := bashTool(t.Context(), dir, cmdRaw, nil)
		if err != nil {
			t.Fatalf("bashTool with explicit timeout failed: %v", err)
		}
		if len(blocks) == 0 || !strings.Contains(blocks[0].Text, "ok") {
			t.Fatalf("bashTool output = %+v, want ok", blocks)
		}

		backend, err := NewRestrictedHostBackend(dir, false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				t.Errorf("close backend: %v", closeErr)
			}
		}()

		blocks, err = backendBash(t.Context(), backend, cmdRaw, nil)
		if err != nil {
			t.Fatalf("backendBash with explicit timeout failed: %v", err)
		}
		if len(blocks) == 0 || !strings.Contains(blocks[0].Text, "ok") {
			t.Fatalf("backendBash output = %+v, want ok", blocks)
		}

		// Also verify explicit shorter timeout reports the explicit value.
		defaultBashTimeout = 10 * time.Second
		shortRaw := json.RawMessage(`{"command":"sleep 5","timeout":0.15}`)
		if _, err := bashTool(t.Context(), dir, shortRaw, nil); err == nil || !strings.Contains(err.Error(), "Command timed out after 0.15 seconds") {
			t.Fatalf("bashTool explicit short timeout err = %v", err)
		}
		if _, err := backendBash(t.Context(), backend, shortRaw, nil); err == nil || !strings.Contains(err.Error(), "Command timed out after 0.15 seconds") {
			t.Fatalf("backendBash explicit short timeout err = %v", err)
		}
	})
}

func TestNonInteractiveCommandEnv(t *testing.T) {
	t.Run("nil base falls back to os.Environ and injects defaults", func(t *testing.T) {
		t.Setenv("DURA_TEST_PRESERVE", "keep-me")
		unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		unsetEnvForTest(t, "GCM_INTERACTIVE")

		got := envMap(nonInteractiveCommandEnv(nil))
		if got["DURA_TEST_PRESERVE"] != "keep-me" {
			t.Fatalf("DURA_TEST_PRESERVE = %q, want keep-me", got["DURA_TEST_PRESERVE"])
		}
		if got["PATH"] == "" {
			t.Fatal("PATH was unexpectedly cleared when base was nil")
		}
		if got["GIT_TERMINAL_PROMPT"] != "0" {
			t.Fatalf("GIT_TERMINAL_PROMPT = %q, want 0", got["GIT_TERMINAL_PROMPT"])
		}
		if !strings.Contains(got["GIT_SSH_COMMAND"], "BatchMode=yes") || !strings.Contains(got["GIT_SSH_COMMAND"], "ConnectTimeout=15") {
			t.Fatalf("GIT_SSH_COMMAND = %q, want non-interactive ssh defaults", got["GIT_SSH_COMMAND"])
		}
		if got["GCM_INTERACTIVE"] != "never" {
			t.Fatalf("GCM_INTERACTIVE = %q, want never", got["GCM_INTERACTIVE"])
		}
	})

	t.Run("does not overwrite explicitly provided variables including empty value", func(t *testing.T) {
		base := []string{
			"PATH=/custom/bin",
			"GIT_TERMINAL_PROMPT=1",
			"GIT_SSH_COMMAND=",
			"GCM_INTERACTIVE=auto",
		}
		got := envMap(nonInteractiveCommandEnv(base))
		if got["PATH"] != "/custom/bin" {
			t.Fatalf("PATH = %q, want /custom/bin", got["PATH"])
		}
		if got["GIT_TERMINAL_PROMPT"] != "1" {
			t.Fatalf("GIT_TERMINAL_PROMPT = %q, want 1", got["GIT_TERMINAL_PROMPT"])
		}
		if v, ok := got["GIT_SSH_COMMAND"]; !ok || v != "" {
			t.Fatalf("GIT_SSH_COMMAND = (%q, %v), want empty preserved", v, ok)
		}
		if got["GCM_INTERACTIVE"] != "auto" {
			t.Fatalf("GCM_INTERACTIVE = %q, want auto", got["GCM_INTERACTIVE"])
		}
	})

	t.Run("runBashOutput propagates defaults and honors explicit env overrides", func(t *testing.T) {
		dir := t.TempDir()
		unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		unsetEnvForTest(t, "GCM_INTERACTIVE")

		res, err := RunBash(t.Context(), dir, `printf '%s|%s|%s\n' "$GIT_TERMINAL_PROMPT" "$GCM_INTERACTIVE" "$GIT_SSH_COMMAND"`, nil)
		if err != nil {
			t.Fatalf("RunBash: %v", err)
		}
		if !strings.Contains(res.Output, "0|never|ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=2") {
			t.Fatalf("RunBash env output = %q", res.Output)
		}

		t.Setenv("GIT_SSH_COMMAND", "ssh -F /custom/config")
		res, err = RunBash(t.Context(), dir, `printf '%s\n' "$GIT_SSH_COMMAND"`, nil)
		if err != nil {
			t.Fatalf("RunBash with override: %v", err)
		}
		if strings.TrimSpace(res.Output) != "ssh -F /custom/config" {
			t.Fatalf("RunBash override output = %q, want custom GIT_SSH_COMMAND", res.Output)
		}
	})
}
