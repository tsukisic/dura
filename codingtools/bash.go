package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

// DefaultBashTimeout is the fallback execution timeout applied by the bash tool
// when the caller does not specify an explicit timeout.
const DefaultBashTimeout = 120 * time.Second

// defaultBashTimeout can be overridden by package tests to shorten timeout tests.
var defaultBashTimeout = DefaultBashTimeout

const (
	defaultGitSSHCommand  = "ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=2"
	gitConfigProbeTimeout = 500 * time.Millisecond
)

var nonInteractiveEnvDefaults = []struct {
	key   string
	value string
}{
	{key: "GIT_TERMINAL_PROMPT", value: "0"},
	{key: "GCM_INTERACTIVE", value: "never"},
}

// nonInteractiveCommandEnv returns a copy of base (or os.Environ() when base is
// empty) with non-interactive Git/SSH defaults injected only when they do not
// override explicitly configured values. GIT_SSH_COMMAND is omitted whenever
// GIT_SSH_COMMAND, non-empty GIT_SSH, or Git's core.sshCommand is already set
// for cwd.
func nonInteractiveCommandEnv(ctx context.Context, cwd string, base []string) []string {
	if len(base) == 0 {
		base = os.Environ()
	}
	env := make([]string, len(base), len(base)+len(nonInteractiveEnvDefaults)+1)
	copy(env, base)
	present := make(map[string]string, len(env))
	for _, entry := range env {
		if key, val, ok := strings.Cut(entry, "="); ok {
			present[key] = val
		}
	}
	for _, def := range nonInteractiveEnvDefaults {
		if _, exists := present[def.key]; !exists {
			env = append(env, def.key+"="+def.value)
		}
	}
	_, hasSSHCommand := present["GIT_SSH_COMMAND"]
	hasGitSSH := strings.TrimSpace(present["GIT_SSH"]) != ""
	if !hasSSHCommand && !hasGitSSH && !hasConfiguredGitSSHCommand(ctx, cwd, env) {
		env = append(env, "GIT_SSH_COMMAND="+defaultGitSSHCommand)
	}
	return env
}

// hasConfiguredGitSSHCommand reports whether Git resolves a non-empty
// core.sshCommand in cwd under env. Probe failures (e.g. git unavailable,
// key unset, or timeout) return false so the non-interactive fallback still applies.
func hasConfiguredGitSSHCommand(ctx context.Context, cwd string, env []string) bool {
	if ctx.Err() != nil {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, gitConfigProbeTimeout)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, "git", "config", "--get", "core.sshCommand")
	if strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	}
	cmd.Env = env
	out, err := cmd.Output()
	return err == nil && strings.TrimSpace(string(out)) != ""
}

type bashArgs struct {
	Command    *string
	Timeout    *float64
	Background bool
}

func (args bashArgs) effectiveTimeout() time.Duration {
	if args.Timeout != nil {
		return time.Duration(*args.Timeout * float64(time.Second))
	}
	return defaultBashTimeout
}

func decodeBashArgs(raw json.RawMessage) (bashArgs, error) {
	var args bashArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	if args.Command == nil {
		return args, errors.New("command must be a string")
	}
	const maxTimeoutSeconds = (1<<31 - 1) / 1000.0
	if args.Timeout != nil && (*args.Timeout <= 0 || *args.Timeout > maxTimeoutSeconds) {
		return args, fmt.Errorf("invalid timeout: expected a positive number of seconds up to %g", maxTimeoutSeconds)
	}
	if err := CheckDestructiveBashCommand(*args.Command); err != nil {
		return args, err
	}
	return args, nil
}

func (args bashArgs) context(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := args.effectiveTimeout()
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, timeout, errBashTimeout)
}

func bashTool(ctx context.Context, cwd string, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	if args.Background {
		return nil, errors.New("background bash is unavailable in this session")
	}
	ctx, cancel := args.context(ctx)
	defer cancel()
	started := time.Now()
	output, result, err := runBash(ctx, cwd, *args.Command, update)
	if err != nil {
		return nil, err
	}
	tail, notice := output.tailResult()
	text := tail + notice
	preview := ToolPreview{Name: "bash", TotalLines: output.lines(), Notice: notice, Elapsed: time.Since(started)}
	if result.interrupted != nil {
		return nil, fmt.Errorf("%s: %w", withStatus(text, args.interruptionStatus(ctx, result)), result.interrupted)
	}
	if result.outputErr != nil {
		return nil, errors.New(withStatus(text, result.outputErr.Error()))
	}
	if result.waitErr != nil {
		code := exitCode(result.waitErr)
		if code < 0 {
			return nil, errors.New(withStatus(text, result.waitErr.Error()))
		}
		return nil, errors.New(withStatus(text, fmt.Sprintf("Command exited with code %d", code)))
	}
	if text == "" {
		text = "(no output)"
	}
	return previewResult(text, preview), nil
}

func (args bashArgs) interruptionStatus(ctx context.Context, result processResult) string {
	if !errors.Is(context.Cause(ctx), errBashTimeout) {
		return "Command aborted"
	}
	status := fmt.Sprintf("Command timed out after %g seconds", args.effectiveTimeout().Seconds())
	if result.exitObserved {
		status += fmt.Sprintf(". The shell exited with code %d, but background processes it started kept the output open until the timeout.", exitCode(result.waitErr))
	}
	return status
}

// ShellResult records the outcome of a shell command.
type ShellResult struct {
	Output         string
	ExitCode       *int
	Cancelled      bool
	Truncated      bool
	FullOutputPath string
}

// RunBash executes a shell command and captures its display output.
func RunBash(ctx context.Context, cwd, command string, update func(string)) (ShellResult, error) {
	output, process, err := runBash(ctx, cwd, command, update)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return ShellResult{Cancelled: true}, nil
		}
		return ShellResult{}, err
	}
	if process.outputErr != nil && process.interrupted == nil {
		return ShellResult{}, process.outputErr
	}
	result := ShellResult{Output: output.result(), Cancelled: process.interrupted != nil, Truncated: output.truncated()}
	if result.Truncated {
		result.FullOutputPath = output.spool.Name()
	}
	if !result.Cancelled {
		code := exitCode(process.waitErr)
		if code < 0 {
			return ShellResult{}, process.waitErr
		}
		result.ExitCode = &code
	}
	return result, nil
}

func runBash(ctx context.Context, cwd, command string, update func(string)) (bashOutput, processResult, error) {
	return runBashOutput(ctx, cwd, command, bashOutput{update: update})
}

func runBashOutput(ctx context.Context, cwd, command string, output bashOutput) (bashOutput, processResult, error) {
	cmd, err := prepareHostCommand(ctx, cwd, command)
	if err != nil {
		return bashOutput{}, processResult{}, err
	}
	return runExecOutput(ctx, cmd, output)
}

func prepareHostCommand(ctx context.Context, cwd, command string) (*exec.Cmd, error) {
	if cwd != "" {
		if info, err := os.Stat(cwd); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("working directory does not exist: %s\ncannot execute bash commands", cwd)
		}
	}
	cmd := exec.Command("bash", "-c", command)
	cmd.Dir = cwd
	cmd.Env = nonInteractiveCommandEnv(ctx, cwd, cmd.Env)
	return cmd, nil
}

func runExecOutput(ctx context.Context, cmd *exec.Cmd, output bashOutput) (bashOutput, processResult, error) {
	result, err := runProcess(ctx, cmd, func(reader io.Reader) error {
		_, err := io.Copy(&output, reader)
		return err
	})
	if err != nil {
		return bashOutput{}, processResult{}, err
	}
	return output, result, output.finish()
}

// runExecCmd executes an *exec.Cmd using the shared process-group timeout/kill,
// 50KB/2000-line tail truncation, and temp-file output spooling pipeline.
func runExecCmd(ctx context.Context, cmd *exec.Cmd, timeout time.Duration, update func(string)) (CommandResult, error) {
	started := time.Now()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, errBashTimeout)
		defer cancel()
	}
	output, proc, err := runExecOutput(ctx, cmd, bashOutput{update: update})
	if err != nil {
		return CommandResult{}, err
	}
	tail, notice := output.tailResult()
	res := CommandResult{
		Output:      tail + notice,
		Elapsed:     time.Since(started),
		Interrupted: proc.interrupted,
	}
	if proc.interrupted != nil {
		res.TimedOut = errors.Is(context.Cause(ctx), errBashTimeout)
		res.Canceled = !res.TimedOut
		res.ExitObserved = proc.exitObserved
		if proc.exitObserved {
			res.ExitCode = exitCode(proc.waitErr)
		}
		return res, nil
	}
	if proc.outputErr != nil {
		return res, proc.outputErr
	}
	res.ExitObserved = proc.exitObserved
	res.ExitCode = exitCode(proc.waitErr)
	return res, nil
}

var errBashTimeout = errors.New("bash tool timeout")

func withStatus(output, status string) string {
	if output == "" {
		return status
	}
	return output + "\n\n" + status
}

type bashOutput struct {
	update func(string)

	// Raw bytes are needed for the full transcript. The decoded tail is
	// sufficient for the model and the update callback.
	raw                   bytes.Buffer
	tail                  []byte
	pending               []byte
	spool                 *os.File
	bytes                 int
	newlines              int
	lineBytes             int
	lastCompleteLineBytes int
	lastByte              byte
	err                   error
}

func (o *bashOutput) Write(data []byte) (int, error) {
	n := len(data)
	if o.spool == nil {
		_, _ = o.raw.Write(data)
	} else if _, err := o.spool.Write(data); err != nil {
		o.err = err
		return 0, err
	}

	decoded := append(o.pending, data...)
	o.pending = nil
	// Carry the possible incomplete UTF-8 rune into the next chunk.
	start := len(decoded) - 1
	for start >= 0 && !utf8.RuneStart(decoded[start]) {
		start--
	}
	if start >= 0 && !utf8.FullRune(decoded[start:]) {
		o.pending = bytes.Clone(decoded[start:])
		decoded = decoded[:start]
	}
	o.appendText(strings.ToValidUTF8(string(decoded), "�"))
	if o.spool == nil && (o.truncated() || o.raw.Len() > maxBytes*2) {
		spool, err := os.CreateTemp("", "dura-bash-*.log")
		if err == nil {
			o.spool = spool
			_, err = o.raw.WriteTo(spool)
		}
		if err != nil {
			o.err = err
			return 0, err
		}
	}
	return n, nil
}

func (o *bashOutput) appendText(data string) {
	if data == "" {
		return
	}
	o.bytes += len(data)
	o.lastByte = data[len(data)-1]
	// Include room for the previous newline and the last line terminator.
	const tailBytes = maxBytes + 2
	o.tail = append(o.tail, data...)
	if extra := len(o.tail) - tailBytes; extra > 0 {
		copy(o.tail, o.tail[extra:])
		o.tail = o.tail[:tailBytes]
	}
	o.newlines += strings.Count(data, "\n")
	if last := strings.LastIndexByte(data, '\n'); last >= 0 {
		if prev := strings.LastIndexByte(data[:last], '\n'); prev >= 0 {
			o.lastCompleteLineBytes = last - prev - 1
		} else {
			o.lastCompleteLineBytes = o.lineBytes + last
		}
		o.lineBytes = len(data) - last - 1
	} else {
		o.lineBytes += len(data)
	}
	if o.update != nil {
		o.update(data)
	}
}

func (o *bashOutput) lines() int {
	if o.bytes > 0 && o.lastByte != '\n' {
		return o.newlines + 1
	}
	return o.newlines
}

func (o *bashOutput) truncated() bool {
	return o.bytes > maxBytes || o.lines() > maxLines
}

func (o *bashOutput) finish() error {
	if len(o.pending) != 0 {
		o.appendText("�")
	}
	// A final replacement rune can bring output over the byte cap.
	if o.spool == nil && o.truncated() && o.err == nil {
		o.spool, o.err = os.CreateTemp("", "dura-bash-*.log")
		if o.err == nil {
			_, o.err = o.raw.WriteTo(o.spool)
		}
	}
	if o.spool != nil {
		o.err = errors.Join(o.err, o.spool.Close())
		if o.err != nil || !o.truncated() {
			_ = os.Remove(o.spool.Name()) // best-effort temp spool cleanup
		}
	}
	return o.err
}

func (o *bashOutput) result() string {
	tail, notice := o.tailResult()
	return tail + notice
}

func (o *bashOutput) tailResult() (string, string) {
	if !o.truncated() {
		return string(o.tail), ""
	}
	tail := bytes.TrimSuffix(o.tail, []byte{'\n'})
	lastSize := o.lineBytes
	if o.lastByte == '\n' {
		lastSize = o.lastCompleteLineBytes
	}
	endLine := o.lines()
	if lastSize > maxBytes {
		start := len(tail) - maxBytes
		for start < len(tail) && !utf8.RuneStart(tail[start]) {
			start++
		}
		return string(tail[start:]), fmt.Sprintf("\n\n[Showing last %s of line %d (line is %s). Full output: %s]",
			formatSize(len(tail)-start), endLine, formatSize(lastSize), o.spool.Name())
	}

	start, shown := len(tail)-lastSize, 1
	for start > 0 && shown < maxLines {
		prev := bytes.LastIndexByte(tail[:start-1], '\n') + 1
		if prev == 0 && o.bytes > len(o.tail) || len(tail)-prev > maxBytes {
			break
		}
		start = prev
		shown++
	}
	capNote := ""
	if shown != maxLines || endLine == shown {
		capNote = " (" + formatSize(maxBytes) + " limit)"
	}
	return string(tail[start:]), fmt.Sprintf("\n\n[Showing lines %d-%d of %d%s. Full output: %s]",
		endLine-shown+1, endLine, endLine, capNote, o.spool.Name())
}
