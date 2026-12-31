package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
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
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_SSH_COMMAND", "ssh")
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
		t.Setenv("HOME", t.TempDir())
		t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
		t.Setenv("DURA_TEST_PRESERVE", "keep-me")
		unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		unsetEnvForTest(t, "GIT_SSH")
		unsetEnvForTest(t, "GCM_INTERACTIVE")

		got := envMap(nonInteractiveCommandEnv(t.Context(), t.TempDir(), nil))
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
		home := t.TempDir()
		base := []string{
			"HOME=" + home,
			"GIT_CONFIG_NOSYSTEM=1",
			"PATH=/custom/bin",
			"GIT_TERMINAL_PROMPT=1",
			"GIT_SSH_COMMAND=",
			"GCM_INTERACTIVE=auto",
		}
		got := envMap(nonInteractiveCommandEnv(t.Context(), t.TempDir(), base))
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

	t.Run("preserves explicit GIT_SSH without injecting GIT_SSH_COMMAND", func(t *testing.T) {
		home := t.TempDir()
		base := []string{
			"HOME=" + home,
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_SSH=/usr/local/bin/custom-ssh-wrapper",
		}
		got := envMap(nonInteractiveCommandEnv(t.Context(), t.TempDir(), base))
		if got["GIT_SSH"] != "/usr/local/bin/custom-ssh-wrapper" {
			t.Fatalf("GIT_SSH = %q, want custom wrapper", got["GIT_SSH"])
		}
		if v, exists := got["GIT_SSH_COMMAND"]; exists {
			t.Fatalf("GIT_SSH_COMMAND unexpectedly injected (%q) when GIT_SSH is set", v)
		}
		if got["GIT_TERMINAL_PROMPT"] != "0" || got["GCM_INTERACTIVE"] != "never" {
			t.Fatalf("expected non-SSH git defaults to remain injected: %+v", got)
		}
	})

	t.Run("preserves repository and global core.sshCommand without injecting GIT_SSH_COMMAND", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git binary unavailable")
		}
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
		unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		unsetEnvForTest(t, "GIT_SSH")
		unsetEnvForTest(t, "GCM_INTERACTIVE")

		// Repository-local core.sshCommand suppresses default GIT_SSH_COMMAND.
		repoDir := t.TempDir()
		initCmd := exec.CommandContext(t.Context(), "git", "init", "-q")
		initCmd.Dir = repoDir
		if out, err := initCmd.CombinedOutput(); err != nil {
			t.Fatalf("git init: %v: %s", err, out)
		}
		cfgCmd := exec.CommandContext(t.Context(), "git", "config", "core.sshCommand", "ssh -i /custom/repo_key")
		cfgCmd.Dir = repoDir
		if out, err := cfgCmd.CombinedOutput(); err != nil {
			t.Fatalf("git config core.sshCommand: %v: %s", err, out)
		}

		res, err := RunBash(t.Context(), repoDir, `printf '%s|%s\n' "${GIT_SSH_COMMAND-UNSET}" "$GIT_TERMINAL_PROMPT"`, nil)
		if err != nil {
			t.Fatalf("RunBash in repo with core.sshCommand: %v", err)
		}
		if strings.TrimSpace(res.Output) != "UNSET|0" {
			t.Fatalf("repo core.sshCommand output = %q, want UNSET|0", res.Output)
		}

		// Empty core.sshCommand does not block the non-interactive default.
		emptyCfg := exec.CommandContext(t.Context(), "git", "config", "core.sshCommand", "")
		emptyCfg.Dir = repoDir
		if out, err := emptyCfg.CombinedOutput(); err != nil {
			t.Fatalf("git config empty core.sshCommand: %v: %s", err, out)
		}
		gotEmpty := envMap(nonInteractiveCommandEnv(t.Context(), repoDir, nil))
		if gotEmpty["GIT_SSH_COMMAND"] != defaultGitSSHCommand {
			t.Fatalf("GIT_SSH_COMMAND with empty core.sshCommand = %q, want default", gotEmpty["GIT_SSH_COMMAND"])
		}

		// Global ~/.gitconfig core.sshCommand suppresses default GIT_SSH_COMMAND even outside a git repo.
		globalCfg := filepath.Join(home, ".gitconfig")
		if err := os.WriteFile(globalCfg, []byte("[core]\n\tsshCommand = ssh -i /custom/global_key\n"), 0o600); err != nil {
			t.Fatalf("write global gitconfig: %v", err)
		}
		nonRepoDir := t.TempDir()
		gotGlobal := envMap(nonInteractiveCommandEnv(t.Context(), nonRepoDir, nil))
		if v, exists := gotGlobal["GIT_SSH_COMMAND"]; exists {
			t.Fatalf("GIT_SSH_COMMAND unexpectedly injected (%q) when global core.sshCommand is set", v)
		}
	})

	t.Run("runBashOutput propagates defaults and honors explicit env overrides", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
		dir := t.TempDir()
		unsetEnvForTest(t, "GIT_TERMINAL_PROMPT")
		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		unsetEnvForTest(t, "GIT_SSH")
		unsetEnvForTest(t, "GCM_INTERACTIVE")

		res, err := RunBash(t.Context(), dir, `printf '%s|%s|%s\n' "$GIT_TERMINAL_PROMPT" "$GCM_INTERACTIVE" "$GIT_SSH_COMMAND"`, nil)
		if err != nil {
			t.Fatalf("RunBash: %v", err)
		}
		if !strings.Contains(res.Output, "0|never|"+defaultGitSSHCommand) {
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

		unsetEnvForTest(t, "GIT_SSH_COMMAND")
		t.Setenv("GIT_SSH", "/custom/git-ssh-wrapper")
		res, err = RunBash(t.Context(), dir, `printf '%s|%s\n' "$GIT_SSH" "${GIT_SSH_COMMAND-UNSET}"`, nil)
		if err != nil {
			t.Fatalf("RunBash with GIT_SSH: %v", err)
		}
		if strings.TrimSpace(res.Output) != "/custom/git-ssh-wrapper|UNSET" {
			t.Fatalf("RunBash GIT_SSH output = %q, want /custom/git-ssh-wrapper|UNSET", res.Output)
		}
	})
}

type runExecCmdTestRunner struct {
	policy NormalizedSandboxPolicy
}

func (r *runExecCmdTestRunner) Kind() string                    { return "test-run-exec" }
func (r *runExecCmdTestRunner) Policy() NormalizedSandboxPolicy { return r.policy }
func (r *runExecCmdTestRunner) Close() error                    { return nil }
func (r *runExecCmdTestRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	cmd, err := prepareHostCommand(ctx, cwd, command)
	if err != nil {
		return CommandResult{}, err
	}
	return runExecCmd(ctx, cmd, timeout, update)
}

func TestRunExecCmdTimeoutExitObserved(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("requires bash")
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_SSH_COMMAND", "ssh")

	t.Run("direct runExecCmd preserves exitObserved and exit code on timeout", func(t *testing.T) {
		dir := t.TempDir()
		cmd, err := prepareHostCommand(t.Context(), dir, "echo hi; (sleep 0.8; printf leaked > survived) & exit 7")
		if err != nil {
			t.Fatalf("prepareHostCommand: %v", err)
		}
		res, err := runExecCmd(t.Context(), cmd, 250*time.Millisecond, nil)
		if err != nil {
			t.Fatalf("runExecCmd: %v", err)
		}
		if !res.TimedOut || res.Canceled || !errors.Is(res.Interrupted, context.DeadlineExceeded) {
			t.Fatalf("runExecCmd timeout flags = %+v, want TimedOut=true Canceled=false DeadlineExceeded", res)
		}
		if !res.ExitObserved || res.ExitCode != 7 {
			t.Fatalf("runExecCmd exit = (observed=%v, code=%d), want (true, 7)", res.ExitObserved, res.ExitCode)
		}
		if !strings.Contains(res.Output, "hi") {
			t.Fatalf("runExecCmd output = %q, want hi", res.Output)
		}

		time.Sleep(700 * time.Millisecond)
		if _, statErr := os.Stat(filepath.Join(dir, "survived")); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("background process leaked and created survived (stat err=%v)", statErr)
		}
	})

	t.Run("direct runExecCmd leaves exitObserved false when shell hangs until timeout", func(t *testing.T) {
		dir := t.TempDir()
		cmd, err := prepareHostCommand(t.Context(), dir, "sleep 30")
		if err != nil {
			t.Fatalf("prepareHostCommand: %v", err)
		}
		res, err := runExecCmd(t.Context(), cmd, 200*time.Millisecond, nil)
		if err != nil {
			t.Fatalf("runExecCmd: %v", err)
		}
		if !res.TimedOut || res.Canceled || !errors.Is(res.Interrupted, context.DeadlineExceeded) {
			t.Fatalf("runExecCmd timeout flags = %+v, want TimedOut=true Canceled=false DeadlineExceeded", res)
		}
		if res.ExitObserved || res.ExitCode != 0 {
			t.Fatalf("runExecCmd exit = (observed=%v, code=%d), want (false, 0)", res.ExitObserved, res.ExitCode)
		}
	})

	t.Run("direct runExecCmd records exitObserved on normal exit", func(t *testing.T) {
		dir := t.TempDir()
		cmd, err := prepareHostCommand(t.Context(), dir, "echo ok; exit 5")
		if err != nil {
			t.Fatalf("prepareHostCommand: %v", err)
		}
		res, err := runExecCmd(t.Context(), cmd, 5*time.Second, nil)
		if err != nil {
			t.Fatalf("runExecCmd: %v", err)
		}
		if res.TimedOut || res.Canceled || res.Interrupted != nil || !res.ExitObserved || res.ExitCode != 5 {
			t.Fatalf("runExecCmd normal exit = %+v, want ExitObserved=true ExitCode=5", res)
		}
		if !strings.Contains(res.Output, "ok") {
			t.Fatalf("runExecCmd output = %q, want ok", res.Output)
		}
	})

	t.Run("backendBash with runExecCmd runner formats exit-before-timeout diagnostics", func(t *testing.T) {
		dir := t.TempDir()
		canonDir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			t.Fatal(err)
		}
		policy := SandboxPolicy{Root: canonDir, WritableRoots: []string{canonDir}}
		norm, err := NormalizeSandboxPolicy(policy)
		if err != nil {
			t.Fatalf("NormalizeSandboxPolicy: %v", err)
		}
		runner := &runExecCmdTestRunner{policy: norm}
		backend, err := NewRestrictedHostBackendWithSandbox(canonDir, false, runner, policy)
		if err != nil {
			t.Fatalf("NewRestrictedHostBackendWithSandbox: %v", err)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				t.Errorf("close backend: %v", closeErr)
			}
		}()

		raw := json.RawMessage(`{"command":"echo hi; (sleep 0.8; printf leaked > survived_runner) & exit 7","timeout":0.25}`)
		_, err = backendBash(t.Context(), backend, raw, nil)
		if err == nil {
			t.Fatal("expected timeout error from backendBash")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("backendBash err = %v, want context.DeadlineExceeded", err)
		}
		const wantDiag = "The shell exited with code 7, but background processes it started kept the output open until the timeout."
		if !strings.Contains(err.Error(), wantDiag) {
			t.Fatalf("backendBash err = %q, want %q", err.Error(), wantDiag)
		}

		hangRaw := json.RawMessage(`{"command":"sleep 30","timeout":0.2}`)
		_, err = backendBash(t.Context(), backend, hangRaw, nil)
		if err == nil {
			t.Fatal("expected timeout error for hanging shell")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("backendBash hang err = %v, want context.DeadlineExceeded", err)
		}
		if !strings.Contains(err.Error(), "Command timed out after 0.2 seconds") {
			t.Fatalf("backendBash hang err = %q, want timeout message", err.Error())
		}
		if strings.Contains(err.Error(), "The shell exited with code") {
			t.Fatalf("backendBash hang err = %q, must not claim shell exited", err.Error())
		}

		time.Sleep(550 * time.Millisecond)
		if _, statErr := os.Stat(filepath.Join(canonDir, "survived_runner")); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("background process leaked and created survived_runner (stat err=%v)", statErr)
		}
	})
}
